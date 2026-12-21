using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using ServiceLib.UdpTest;

namespace ServiceLib.Services;

public class SpeedtestService(Config config, Func<SpeedTestResult, Task> updateFunc)
{
    private static readonly string _tag = "SpeedtestService";

    // completedIds 的值是状态位:ping 已出结果 / 该节点所需的全部阶段已结束
    private const byte StatePingDone = 1;
    private const byte StateDone = 2;
    private const byte StateAll = StatePingDone | StateDone;

    private static readonly TimeSpan CoreReadyTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan IpInfoTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan TcpingTimeout = TimeSpan.FromSeconds(5);

    private readonly Config _config = config;
    private readonly Func<SpeedTestResult, Task>? _updateFunc = updateFunc;
    private readonly Lock _runLock = new();
    private readonly List<CancellationTokenSource> _runCtsList = [];

    // 配置统一实时读取并做下限保护
    private int PageSize => Math.Max(1, _config.SpeedTestItem.SpeedTestPageSize ?? Global.SpeedTestPageSize);
    private TimeSpan DelayInterval => TimeSpan.FromSeconds(Math.Max(0, _config.SpeedTestItem.SpeedTestDelayInterval ?? 1));
    private int MixedConcurrency => Math.Max(1, _config.SpeedTestItem.MixedConcurrencyCount);
    private int SpeedTestTimeoutSeconds => Math.Max(1, _config.SpeedTestItem.SpeedTestTimeout);

    #region Loop control

    public Task RunLoop(ESpeedActionType actionType, List<ProfileItem> selecteds, CancellationToken ct = default)
    {
        CancellationTokenSource runCts;
        lock (_runLock)
        {
            runCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            _runCtsList.Add(runCts);
        }

        return RunLoopAsync(actionType, selecteds, runCts);
    }

    public void ExitLoop()
    {
        List<CancellationTokenSource> listToCancel;
        lock (_runLock)
        {
            listToCancel = _runCtsList.ToList();
        }

        foreach (var cts in listToCancel)
        {
            try
            {
                cts.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // Ignored
            }
        }

        // "已停止"消息由 RunAsync 的取消分支统一发送,这里不再重复发送
    }

    private async Task RunLoopAsync(ESpeedActionType actionType, List<ProfileItem> selecteds,
        CancellationTokenSource runCts)
    {
        try
        {
            await RunAsync(actionType, selecteds, runCts.Token);
        }
        catch (OperationCanceledException) when (runCts.IsCancellationRequested)
        {
            // Ignored
        }
        catch (Exception ex)
        {
            Logging.SaveLog(_tag, ex);
        }
        finally
        {
            try
            {
                try
                {
                    await ProfileExManager.Instance.SaveTo();
                }
                catch (Exception ex)
                {
                    Logging.SaveLog(_tag, ex);
                }

                await SafeUpdateAsync("", ResUI.SpeedtestingCompleted);
            }
            finally
            {
                // 无论上面是否出错,都保证清理
                lock (_runLock)
                {
                    _runCtsList.Remove(runCts);
                }

                runCts.Dispose();
            }
        }
    }

    private async Task RunAsync(ESpeedActionType actionType, List<ProfileItem> selecteds, CancellationToken ct)
    {
        List<ServerTestItem> lstSelected = [];
        var completedIds = new ConcurrentDictionary<string, byte>();
        try
        {
            lstSelected = await GetClearItem(actionType, selecteds);

            switch (actionType)
            {
                case ESpeedActionType.Tcping:
                    await RunTcpingAsync(lstSelected, completedIds, ct);
                    break;
                case ESpeedActionType.Realping:
                    await RunRealPingBatchAsync(lstSelected, completedIds, ct);
                    break;
                case ESpeedActionType.UdpTest:
                    await RunUdpTestBatchAsync(lstSelected, completedIds, ct);
                    break;
                case ESpeedActionType.Speedtest:
                    await RunMixedTestAsync(lstSelected, completedIds, 1, true, ct);
                    break;
                case ESpeedActionType.Mixedtest:
                    await RunMixedTestAsync(lstSelected, completedIds, MixedConcurrency, true, ct);
                    break;
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            await SafeUpdateAsync("", ResUI.SpeedtestingStop);
            await SetUnfinishedAsync(lstSelected, completedIds, actionType, ResUI.SpeedtestingSkip);
        }
        catch (Exception ex)
        {
            Logging.SaveLog(_tag, ex);
            await SafeUpdateAsync("", ex.Message);
            // 异常中断时,未完成项不能一直停在"测试中"
            await SetUnfinishedAsync(lstSelected, completedIds, actionType, ResUI.SpeedtestingSkip);
        }
    }

    #endregion

    #region Prepare / result helpers

    private static bool IsTestable(ProfileItem it)
    {
        return !it.IndexId.IsNullOrEmpty()
               && it.ConfigType != EConfigType.Custom
               && (it.ConfigType.IsComplexType() || it.Port > 0);
    }

    private async Task<List<ServerTestItem>> GetClearItem(ESpeedActionType actionType, List<ProfileItem> selecteds)
    {
        var lstSelected = new List<ServerTestItem>(selecteds.Count);
        var ids = selecteds.Where(IsTestable).Select(it => it.IndexId).ToList();
        var profileMap = await ConfigDbQuery.GetProfileItemsByIndexIdsAsMap(ids);

        for (var i = 0; i < selecteds.Count; i++)
        {
            var it = selecteds[i];
            if (!IsTestable(it))
            {
                continue;
            }

            // Profile 与 Address/Port 统一取自数据库中的最新数据(取不到时回退到传入快照)
            var profile = profileMap.GetValueOrDefault(it.IndexId, it);
            lstSelected.Add(new ServerTestItem()
            {
                IndexId = it.IndexId,
                Address = profile.Address,
                Port = profile.Port,
                ConfigType = it.ConfigType,
                QueueNum = i,
                Profile = profile,
                CoreType = AppManager.Instance.GetCoreType(profile, it.ConfigType),
            });
        }

        //clear test result
        await SetTestResultAsync(lstSelected, actionType, ResUI.Speedtesting);

        if (lstSelected.Count > 1 &&
            (actionType == ESpeedActionType.Speedtest || actionType == ESpeedActionType.Mixedtest))
        {
            NoticeManager.Instance.Enqueue(ResUI.SpeedtestingPressEscToExit);
        }

        return lstSelected;
    }

    private async Task SetTestResultAsync(IEnumerable<ServerTestItem> lstSelected, ESpeedActionType actionType,
        string message)
    {
        foreach (var it in lstSelected)
        {
            switch (actionType)
            {
                case ESpeedActionType.Tcping:
                case ESpeedActionType.Realping:
                case ESpeedActionType.UdpTest:
                    await UpdateFunc(it.IndexId, message, "");
                    break;
                case ESpeedActionType.Speedtest:
                    // 跳过/失败的测试不能留下上一次的速度参与排序
                    ProfileExManager.Instance.SetTestSpeed(it.IndexId, 0);
                    await UpdateFunc(it.IndexId, "", message);
                    break;
                case ESpeedActionType.Mixedtest:
                    ProfileExManager.Instance.SetTestSpeed(it.IndexId, 0);
                    await UpdateFunc(it.IndexId, message, message);
                    break;
            }
        }
    }

    /// <summary>
    ///     把未完成的项标记为 message。Mixedtest 中"已出延迟、只差测速"的项只重置速度列,保留延迟结果。
    /// </summary>
    private async Task SetUnfinishedAsync(List<ServerTestItem> items,
        ConcurrentDictionary<string, byte> completedIds, ESpeedActionType actionType, string message)
    {
        foreach (var it in items)
        {
            if (HasState(completedIds, it.IndexId, StateDone))
            {
                continue;
            }

            try
            {
                if (actionType == ESpeedActionType.Mixedtest && HasState(completedIds, it.IndexId, StatePingDone))
                {
                    ProfileExManager.Instance.SetTestSpeed(it.IndexId, 0);
                    await UpdateFunc(it.IndexId, "", message);
                }
                else
                {
                    await SetTestResultAsync([it], actionType, message);
                }
            }
            catch (Exception ex)
            {
                Logging.SaveLog(_tag, ex);
            }
        }
    }

    /// <summary>
    ///     重试耗尽后仍无结果的项,统一记为 -1,避免停在"测试中"。
    /// </summary>
    private async Task MarkDelayFailedAsync(List<ServerTestItem> items,
        ConcurrentDictionary<string, byte> completedIds)
    {
        foreach (var it in items)
        {
            if (HasState(completedIds, it.IndexId, StateDone))
            {
                continue;
            }

            try
            {
                await ReportDelayAsync(it, -1, completedIds, StateAll);
            }
            catch (Exception ex)
            {
                Logging.SaveLog(_tag, ex);
            }
        }
    }

    private async Task ReportDelayAsync(ServerTestItem it, int delay,
        ConcurrentDictionary<string, byte> completedIds, byte states)
    {
        ProfileExManager.Instance.SetTestDelay(it.IndexId, delay);
        await UpdateFunc(it.IndexId, delay.ToString());
        MarkState(completedIds, it.IndexId, states);
    }

    private static void MarkState(ConcurrentDictionary<string, byte> completedIds, string indexId, byte flags)
    {
        completedIds.AddOrUpdate(indexId, flags, (_, old) => (byte)(old | flags));
    }

    private static bool HasState(ConcurrentDictionary<string, byte> completedIds, string indexId, byte flag)
    {
        return completedIds.TryGetValue(indexId, out var v) && (v & flag) != 0;
    }

    #endregion

    #region Tcping

    private async Task RunTcpingAsync(List<ServerTestItem> selecteds,
        ConcurrentDictionary<string, byte> completedIds, CancellationToken ct)
    {
        var pageSize = Math.Min(selecteds.Count, PageSize);
        // Tcping 不启动核心,无需按核心类型分组
        var lstBatch = GetTestBatchItem(selecteds, pageSize, false);

        for (var i = 0; i < lstBatch.Count; i++)
        {
            ct.ThrowIfCancellationRequested();
            var lst = lstBatch[i];
            var parallelOptions = new ParallelOptions
            {
                MaxDegreeOfParallelism = lst.Count,
                CancellationToken = ct,
            };

            await Parallel.ForEachAsync(lst, parallelOptions, async (item, innerCt) =>
            {
                try
                {
                    var responseTime = -1;
                    try
                    {
                        responseTime = await GetTcpingTime(item.Address, item.Port, innerCt);
                    }
                    catch (OperationCanceledException) when (innerCt.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        Logging.SaveLog(_tag, ex);
                    }

                    await ReportDelayAsync(item, responseTime, completedIds, StateAll);
                }
                catch (OperationCanceledException) when (innerCt.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    Logging.SaveLog(_tag, ex);
                }
            });

            await DelayBetweenBatchesAsync(i, lstBatch.Count, ct);
        }
    }

    private static async Task<int> GetTcpingTime(string? host, int port, CancellationToken ct)
    {
        if (host.IsNullOrEmpty() || port <= 0)
        {
            return -1;
        }

        // 5 秒超时同时覆盖 DNS 解析与连接
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(TcpingTimeout);

        try
        {
            var ip = await ResolveAsync(host!, timeoutCts.Token);
            using var socket = new Socket(ip.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
            var timer = Stopwatch.StartNew();
            await socket.ConnectAsync(new IPEndPoint(ip, port), timeoutCts.Token).ConfigureAwait(false);
            return (int)timer.ElapsedMilliseconds;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw; // 用户取消不能记成 -1
        }
        catch
        {
            return -1;
        }
    }

    private static async Task<IPAddress> ResolveAsync(string host, CancellationToken ct)
    {
        if (IPAddress.TryParse(host, out var ip))
        {
            return ip;
        }

        var list = await Dns.GetHostAddressesAsync(host, ct);
        // 优先 IPv4,避免选到不可达的 IPv6
        return list.FirstOrDefault(a => a.AddressFamily == AddressFamily.InterNetwork) ?? list.First();
    }

    #endregion

    #region Core based batch tests (Realping / Udp)

    private async Task RunRealPingBatchAsync(List<ServerTestItem> lstSelected,
        ConcurrentDictionary<string, byte> completedIds, CancellationToken ct)
    {
        await RunBatchesWithRetryAsync(
            lstSelected,
            completedIds,
            (it, token) => DoRealPing(it, completedIds, true, token),
            // 批量重试降到足够小后,改为每个节点单独起核心
            failed => RunMixedTestAsync(failed, completedIds, MixedConcurrency, false, ct),
            ct);

        await MarkDelayFailedAsync(lstSelected, completedIds);
    }

    private async Task RunUdpTestBatchAsync(List<ServerTestItem> lstSelected,
        ConcurrentDictionary<string, byte> completedIds, CancellationToken ct)
    {
        await RunBatchesWithRetryAsync(
            lstSelected,
            completedIds,
            (it, token) => DoUdpTest(it, completedIds, token),
            null,
            ct);

        await MarkDelayFailedAsync(lstSelected, completedIds);
    }

    /// <summary>
    ///     分批测试;失败(未出结果)的项按"页大小减半"重试,直到页大小为 1。
    ///     重试按核心类型重新分组,不会把 Xray 与 sing-box 的节点混在同一批。
    /// </summary>
    private async Task RunBatchesWithRetryAsync(List<ServerTestItem> items,
        ConcurrentDictionary<string, byte> completedIds,
        Func<ServerTestItem, CancellationToken, Task> testOne,
        Func<List<ServerTestItem>, Task>? singleCoreFallback,
        CancellationToken ct)
    {
        var pending = items;
        var size = Math.Max(1, Math.Min(items.Count, PageSize));

        while (pending.Count > 0)
        {
            var batches = GetTestBatchItem(pending, size);
            List<ServerTestItem> failed = [];

            for (var i = 0; i < batches.Count; i++)
            {
                ct.ThrowIfCancellationRequested();
                var batch = batches[i];
                await RunCoreBatchAsync(batch, completedIds, testOne, ct);
                failed.AddRange(batch.Where(it => !HasState(completedIds, it.IndexId, StateDone)));
                await DelayBetweenBatchesAsync(i, batches.Count, ct);
            }

            if (failed.Count == 0 || size <= 1)
            {
                return;
            }

            ct.ThrowIfCancellationRequested();
            await UpdateFunc("", string.Format(ResUI.SpeedtestingTestFailedPart, failed.Count));

            var next = size / 2;
            if (singleCoreFallback != null && next <= MixedConcurrency)
            {
                await singleCoreFallback(failed);
                return;
            }

            pending = failed;
            size = next;
        }
    }

    /// <summary>
    ///     一批节点共用一个核心进程。核心起不来或单项异常时不抛出,由调用方通过 completedIds 判断哪些项未完成。
    /// </summary>
    private async Task RunCoreBatchAsync(List<ServerTestItem> batch,
        ConcurrentDictionary<string, byte> completedIds,
        Func<ServerTestItem, CancellationToken, Task> testOne, CancellationToken ct)
    {
        ProcessService? processService = null;
        try
        {
            processService = await CoreManager.Instance.LoadCoreConfigSpeedtest(batch);
            if (processService is null)
            {
                return;
            }

            await WaitCoreReadyAsync(batch.Where(it => it.AllowTest).Select(it => it.Port), ct);

            var parallelOptions = new ParallelOptions
            {
                MaxDegreeOfParallelism = batch.Count,
                CancellationToken = ct,
            };

            await Parallel.ForEachAsync(batch, parallelOptions, async (it, innerCt) =>
            {
                try
                {
                    if (!it.AllowTest)
                    {
                        await UpdateFunc(it.IndexId, ResUI.SpeedtestingSkip);
                        MarkState(completedIds, it.IndexId, StateAll);
                        return;
                    }

                    await testOne(it, innerCt);
                }
                catch (OperationCanceledException) when (innerCt.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    Logging.SaveLog(_tag, ex);
                }
            });
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            Logging.SaveLog(_tag, ex);
        }
        finally
        {
            await StopProcessSafeAsync(processService);
        }
    }

    #endregion

    #region Mixed / Speed test

    private async Task RunMixedTestAsync(List<ServerTestItem> selecteds,
        ConcurrentDictionary<string, byte> completedIds, int concurrencyCount, bool blSpeedTest,
        CancellationToken ct)
    {
        var parallelOptions = new ParallelOptions
        {
            MaxDegreeOfParallelism = Math.Max(1, concurrencyCount),
            CancellationToken = ct,
        };

        await Parallel.ForEachAsync(selecteds, parallelOptions, async (it, innerCt) =>
        {
            innerCt.ThrowIfCancellationRequested();
            ProcessService? processService = null;
            try
            {
                processService = await CoreManager.Instance.LoadCoreConfigSpeedtest(it);
                if (processService is null)
                {
                    ProfileExManager.Instance.SetTestDelay(it.IndexId, -1);
                    await UpdateFunc(it.IndexId, "-1", blSpeedTest ? ResUI.FailedToRunCore : "");
                    MarkState(completedIds, it.IndexId, StateAll);
                    return;
                }

                await WaitCoreReadyAsync([it.Port], innerCt);

                // 需要测速时,延迟阶段不标记"完成",等测速结束后再标记
                var delay = await DoRealPing(it, completedIds, !blSpeedTest, innerCt);
                if (blSpeedTest)
                {
                    if (delay > 0)
                    {
                        await DoSpeedTest(it, completedIds, innerCt);
                    }
                    else
                    {
                        await UpdateFunc(it.IndexId, "", ResUI.SpeedtestingSkip);
                        MarkState(completedIds, it.IndexId, StateAll);
                    }
                }
            }
            catch (OperationCanceledException) when (innerCt.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                Logging.SaveLog(_tag, ex);
                if (blSpeedTest)
                {
                    await SafeUpdateAsync(it.IndexId, "", ex.Message);
                    MarkState(completedIds, it.IndexId, StateAll);
                }
            }
            finally
            {
                await StopProcessSafeAsync(processService);
            }
        });
    }

    private async Task<int> DoRealPing(ServerTestItem it, ConcurrentDictionary<string, byte> completedIds,
        bool markDone, CancellationToken ct)
    {
        var responseTime = -1;
        var pinged = false;
        var states = markDone ? StateAll : StatePingDone;
        try
        {
            using var handler = HttpClientHelper.CreateProxySocketsHttpHandler(it.Port, new());
            handler.ConnectTimeout = Global.LocalFetch;
            using var client = new HttpClient(handler, false);

            responseTime = await ConnectionHandler.GetRealPingTime(client, ct);
            await ReportDelayAsync(it, responseTime, completedIds, states);
            pinged = true;

            if (!_config.UiItem.HideColumnIpInfo && responseTime > 0)
            {
                string ipStr;
                try
                {
                    using var downloadHandle = new DownloadService
                    {
                        Handler = handler,
                        DisposeHandler = false,
                    };
                    // IP 信息查询有独立超时,不拖住整个批次
                    using var ipCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    ipCts.CancelAfter(IpInfoTimeout);
                    var ipInfo = await ConnectionHandler.GetIPInfo(downloadHandle, ipCts.Token);
                    ipStr = ipInfo?.ToString() ?? Global.None;
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                {
                    ipStr = Global.None;
                }

                ProfileExManager.Instance.SetTestIpInfo(it.IndexId, ipStr);
                await UpdateIpInfoFunc(it.IndexId, ipStr);
            }
            else
            {
                await UpdateIpInfoFunc(it.IndexId, ResUI.SpeedtestingSkip);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            Logging.SaveLog(_tag, ex);
            if (!pinged)
            {
                await ReportDelayAsync(it, -1, completedIds, states);
            }
        }

        return responseTime;
    }

    private async Task DoSpeedTest(ServerTestItem it, ConcurrentDictionary<string, byte> completedIds,
        CancellationToken ct)
    {
        await UpdateFunc(it.IndexId, "", ResUI.Speedtesting);

        var url = _config.SpeedTestItem.SpeedTestUrl;

        // handler 的所有权直接交给 DownloadService,避免创建后异常导致泄漏
        using var downloadHandle = new DownloadService
        {
            Handler = HttpClientHelper.CreateProxySocketsHttpHandler(it.Port, new()),
            DisposeHandler = true,
        };

        // 取消只代表用户取消;测速时长由 maxDuration 控制,到时间正常返回最终结果
        await downloadHandle.DownloadDataAsync(url, async (success, msg) =>
        {
            if (decimal.TryParse(msg, NumberStyles.Number, CultureInfo.InvariantCulture, out var dec) && dec >= 0)
            {
                ProfileExManager.Instance.SetTestSpeed(it.IndexId, dec);
            }

            await UpdateFunc(it.IndexId, "", msg);
        }, ct, TimeSpan.FromSeconds(SpeedTestTimeoutSeconds));

        MarkState(completedIds, it.IndexId, StateAll);
    }

    private async Task DoUdpTest(ServerTestItem it, ConcurrentDictionary<string, byte> completedIds,
        CancellationToken ct)
    {
        var responseTime = -1;
        try
        {
            var udpService = UdpTestService.CreateFromTarget(_config.SpeedTestItem.UdpTestTarget, out var udpTestUrl);
            responseTime = (int)(await udpService.SendUdpRequestAsync(udpTestUrl, it.Port, ct)).TotalMilliseconds;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            Logging.SaveLog(_tag, ex);
        }

        await ReportDelayAsync(it, responseTime, completedIds, StateAll);
    }

    #endregion

    #region Utilities

    /// <summary>
    ///     分组策略:核心类型分组(Xray -> sing-box -> 其他),每组按 pageSize 切批。
    ///     groupByCore=false 时(Tcping)不分组。其他核心类型不再被静默丢弃。
    /// </summary>
    private static List<List<ServerTestItem>> GetTestBatchItem(List<ServerTestItem> lstSelected, int pageSize,
        bool groupByCore = true)
    {
        List<List<ServerTestItem>> lstTest = [];
        if (lstSelected.Count == 0)
        {
            return lstTest;
        }

        pageSize = Math.Max(pageSize, 1);

        List<IEnumerable<ServerTestItem>> groups = groupByCore
            ?
            [
                lstSelected.Where(t => t.CoreType == ECoreType.Xray),
                lstSelected.Where(t => t.CoreType == ECoreType.sing_box),
                lstSelected.Where(t => t.CoreType != ECoreType.Xray && t.CoreType != ECoreType.sing_box),
            ]
            : [lstSelected];

        foreach (var group in groups)
        {
            foreach (var chunk in group.Chunk(pageSize))
            {
                lstTest.Add(chunk.ToList());
            }
        }

        return lstTest;
    }

    private async Task DelayBetweenBatchesAsync(int index, int count, CancellationToken ct)
    {
        // 最后一批之后不再等待
        if (index < count - 1)
        {
            await Task.Delay(DelayInterval, ct);
        }
    }

    /// <summary>
    ///     轮询本地入站端口直到可连接(最多 CoreReadyTimeout),代替固定 Delay(1000)。超时则继续,由后续测试自行判定失败。
    /// </summary>
    private static async Task WaitCoreReadyAsync(IEnumerable<int> ports, CancellationToken ct)
    {
        var list = ports.Where(p => p > 0).Distinct().ToList();
        if (list.Count == 0)
        {
            return;
        }

        using var deadlineCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        deadlineCts.CancelAfter(CoreReadyTimeout);
        try
        {
            await Task.WhenAll(list.Select(p => WaitPortAsync(p, deadlineCts.Token)));
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            // 等待超时,继续执行
        }
    }

    private static async Task WaitPortAsync(int port, CancellationToken ct)
    {
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                using var tcp = new TcpClient();
                using var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                attemptCts.CancelAfter(TimeSpan.FromMilliseconds(500));
                await tcp.ConnectAsync(Global.Loopback, port, attemptCts.Token);
                return;
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                // 单次尝试超时,重试
            }
            catch (SocketException)
            {
                // 尚未监听,重试
            }

            await Task.Delay(50, ct);
        }
    }

    private async Task StopProcessSafeAsync(ProcessService? processService)
    {
        if (processService is null)
        {
            return;
        }

        try
        {
            await processService.StopAsync();
        }
        catch (Exception ex)
        {
            Logging.SaveLog(_tag, ex);
        }
    }

    private async Task UpdateFunc(string indexId, string delay, string speed = "")
    {
        if (_updateFunc != null)
        {
            await _updateFunc(new() { IndexId = indexId, Delay = delay, Speed = speed });
        }

        if (indexId.IsNotEmpty() && speed.IsNotEmpty())
        {
            ProfileExManager.Instance.SetTestMessage(indexId, speed);
        }
    }

    /// <summary>
    ///     用于收尾阶段:UI 回调异常只记录,不能中断清理流程。
    /// </summary>
    private async Task SafeUpdateAsync(string indexId, string delay, string speed = "")
    {
        try
        {
            await UpdateFunc(indexId, delay, speed);
        }
        catch (Exception ex)
        {
            Logging.SaveLog(_tag, ex);
        }
    }

    private async Task UpdateIpInfoFunc(string indexId, string ip)
    {
        if (_updateFunc != null)
        {
            await _updateFunc(new() { IndexId = indexId, IpInfo = ip });
        }
    }

    #endregion
}
