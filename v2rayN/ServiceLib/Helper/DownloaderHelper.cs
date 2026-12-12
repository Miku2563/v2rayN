using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Runtime.ExceptionServices;
using System.Text;
using Downloader;
using DownloadService = Downloader.DownloadService;

namespace ServiceLib.Helper;

public class DownloaderHelper : IDisposable
{
    private const int ProgressThrottleMs = 200;

    public HttpMessageHandler Handler { get; init; } = HttpClientHelper.Instance.DirectHandler;
    public bool DisposeHandler { get; init; } = false;

    /// <summary>
    ///     URL 中的 user:pass 是百分号编码的,先解码,再按 UTF-8 做 Base64(Basic 认证)。
    /// </summary>
    public static string EncodeUserInfo(Uri uri)
    {
        return Convert.ToBase64String(Encoding.UTF8.GetBytes(Uri.UnescapeDataString(uri.UserInfo)));
    }

    #region String

    public async Task<string?> DownloadStringAsync(string url, CancellationToken cancellationToken = default)
    {
        if (url.IsNullOrEmpty())
        {
            return null;
        }

        var headers = new WebHeaderCollection();
        var uri = new Uri(url);
        if (uri.UserInfo.IsNotEmpty())
        {
            headers.Add(HttpRequestHeader.Authorization, "Basic " + EncodeUserInfo(uri));
        }

        var downloadOpt = new DownloadConfiguration
        {
            MaxTryAgainOnFailure = 2,
            RequestConfiguration = new RequestConfiguration { Headers = headers },
            CustomHttpMessageHandlerFactory = GetHandler,
        };

        // 不在事件里 throw(会被库吞掉或在回调线程上崩溃),只记录,await 之后再抛
        Exception? error = null;
        var cancelled = false;

        await using var downloader = new DownloadService(downloadOpt);
        downloader.DownloadFileCompleted += (_, e) =>
        {
            if (e.Cancelled)
            {
                cancelled = true;
            }
            else if (e.Error != null)
            {
                error = e.Error;
            }
        };

        await using var stream = await downloader.DownloadFileTaskAsync(url, cancellationToken);

        cancellationToken.ThrowIfCancellationRequested();
        if (cancelled)
        {
            throw new OperationCanceledException("Download was cancelled.");
        }

        if (error != null)
        {
            ExceptionDispatchInfo.Capture(error).Throw();
        }

        if (stream is null)
        {
            return null;
        }

        if (stream.CanSeek)
        {
            stream.Position = 0;
        }

        using StreamReader reader = new(stream);
        return await reader.ReadToEndAsync(cancellationToken);
    }

    #endregion

    #region Speed test

    /// <summary>
    ///     流式读取并丢弃数据,不落内存、不重试。
    ///     速度 = 首字节之后的总字节数 / 耗时(平均值,单位 MB/s,InvariantCulture)。
    ///     maxDuration 到时视为"测速结束"并正常返回最终结果;ct 取消(用户取消)则抛 OperationCanceledException。
    ///     失败且没有任何数据时抛出异常。
    /// </summary>
    public async Task DownloadDataAsync4Speed(string url, Func<string, Task> onProgress,
        TimeSpan? maxDuration = null, CancellationToken ct = default)
    {
        if (url.IsNullOrEmpty())
        {
            throw new ArgumentNullException(nameof(url));
        }

        using var limitCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        if (maxDuration is { } duration && duration > TimeSpan.Zero)
        {
            limitCts.CancelAfter(duration);
        }

        var limitToken = limitCts.Token;

        using var client = new HttpClient(Handler, false) { Timeout = Timeout.InfiniteTimeSpan };
        var buffer = ArrayPool<byte>.Shared.Rent(64 * 1024);

        Stopwatch? sw = null; // 收到首个数据块时开始计时
        long bytesAfterFirst = 0;
        var lastReportMs = 0L;
        Exception? failure = null;
        var timedOut = false;

        try
        {
            using var resp = await client.GetAsync(url, HttpCompletionOption.ResponseHeadersRead, limitToken);
            resp.EnsureSuccessStatusCode();
            await using var stream = await resp.Content.ReadAsStreamAsync(limitToken);

            int n;
            while ((n = await stream.ReadAsync(buffer.AsMemory(), limitToken)) > 0)
            {
                if (sw is null)
                {
                    sw = Stopwatch.StartNew();
                    continue;
                }

                bytesAfterFirst += n;
                if (sw.ElapsedMilliseconds - lastReportMs >= 1000)
                {
                    lastReportMs = sw.ElapsedMilliseconds;
                    await onProgress(FormatSpeed(bytesAfterFirst, sw));
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            if (limitToken.IsCancellationRequested)
            {
                timedOut = true; // 到达测速时长
            }
            else
            {
                failure = ex;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        ct.ThrowIfCancellationRequested();

        if (sw is not null && bytesAfterFirst > 0)
        {
            await onProgress(FormatSpeed(bytesAfterFirst, sw));
            return;
        }

        if (failure != null)
        {
            ExceptionDispatchInfo.Capture(failure).Throw();
        }

        if (timedOut)
        {
            throw new TimeoutException("Speed test timed out");
        }

        await onProgress("0");
    }

    private static string FormatSpeed(long bytes, Stopwatch sw)
    {
        var seconds = Math.Max(sw.Elapsed.TotalSeconds, 0.001);
        return (bytes / seconds / 1000 / 1000).ToString("#0.0", CultureInfo.InvariantCulture);
    }

    #endregion

    #region File

    /// <summary>
    ///     下载单个文件:先写 .part 临时文件,校验通过后原子替换目标文件。
    ///     失败 / 取消会抛出异常,并保留旧文件。
    /// </summary>
    public async Task DownloadFileAsync(FileDownloadRequest request, Action<FileDownloadState> onProgress,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.FilePath.IsNullOrEmpty())
        {
            throw new ArgumentNullException(nameof(request.FilePath));
        }

        EnsureDirectory(request.FilePath);
        var tmpPath = request.FilePath + ".part";

        var downloadOpt = new DownloadConfiguration
        {
            ChunkCount = 16,
            ParallelDownload = true,
            ParallelCount = 4,
            MinimumChunkSize = 2 * 1024 * 1024, // 2 MB
            MinimumSizeOfChunking = 4 * 1024 * 1024, // 4 MB
            CustomHttpMessageHandlerFactory = GetHandler,
        };

        var gate = new Lock();
        var state = new FileDownloadState { Request = request };
        var lastNotify = 0L;

        void Update(Func<FileDownloadState, FileDownloadState> mutate, bool force)
        {
            lock (gate)
            {
                state = mutate(state);
                if (!force)
                {
                    var now = Environment.TickCount64;
                    if (now - lastNotify < ProgressThrottleMs)
                    {
                        return;
                    }

                    lastNotify = now;
                }

                onProgress(state);
            }
        }

        await DownloadToTempAsync(request, tmpPath, downloadOpt, (m, f) => Update(m, f), cancellationToken);

        try
        {
            File.Move(tmpPath, request.FilePath, true);
        }
        catch
        {
            DeleteQuietly(tmpPath);
            throw;
        }
    }

    /// <summary>
    ///     批量下载小文件(4 路并行)。全部下载成功后才统一替换目标文件;任一失败则取消其余并抛出首个错误,
    ///     已下载的临时文件会被清理,不会留下"部分更新"的目录。
    /// </summary>
    public async Task DownloadSmallFilesAsync(List<FileDownloadRequest> requests,
        Action<ReadOnlyMemory<FileDownloadState>> onProgress, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        if (requests.Count == 0)
        {
            return;
        }

        var states = new FileDownloadState[requests.Count];
        var tmpPaths = new string[requests.Count];
        for (var i = 0; i < requests.Count; i++)
        {
            states[i] = new FileDownloadState { Request = requests[i] };
            EnsureDirectory(requests[i].FilePath);
            tmpPaths[i] = requests[i].FilePath + ".part";
        }

        var gate = new Lock();
        var lastNotify = 0L;

        void Update(int index, Func<FileDownloadState, FileDownloadState> mutate, bool force)
        {
            lock (gate)
            {
                states[index] = mutate(states[index]);
                if (!force)
                {
                    var now = Environment.TickCount64;
                    if (now - lastNotify < ProgressThrottleMs)
                    {
                        return;
                    }

                    lastNotify = now;
                }

                // 传快照,消费方拿到的不会被并发修改
                onProgress(states.ToArray());
            }
        }

        using var failCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        Exception? firstError = null;
        var allSucceeded = false;

        try
        {
            var parallelOptions = new ParallelOptions
            {
                MaxDegreeOfParallelism = 4,
                CancellationToken = failCts.Token,
            };

            try
            {
                await Parallel.ForEachAsync(Enumerable.Range(0, requests.Count), parallelOptions,
                    async (index, token) =>
                    {
                        try
                        {
                            var downloadOpt = new DownloadConfiguration
                            {
                                CustomHttpMessageHandlerFactory = GetHandler,
                            };
                            await DownloadToTempAsync(requests[index], tmpPaths[index], downloadOpt,
                                (m, f) => Update(index, m, f), token);
                        }
                        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch (OperationCanceledException) when (failCts.IsCancellationRequested)
                        {
                            // 被其他文件的失败连带取消
                        }
                        catch (Exception ex)
                        {
                            if (Interlocked.CompareExchange(ref firstError, ex, null) == null)
                            {
                                failCts.Cancel();
                            }
                        }
                    });
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested
                                                     && firstError != null)
            {
                // Parallel 因内部取消而终止,真正的原因在 firstError
            }

            cancellationToken.ThrowIfCancellationRequested();
            if (firstError != null)
            {
                ExceptionDispatchInfo.Capture(firstError).Throw();
            }

            for (var i = 0; i < requests.Count; i++)
            {
                File.Move(tmpPaths[i], requests[i].FilePath, true);
            }

            allSucceeded = true;
        }
        finally
        {
            if (!allSucceeded)
            {
                foreach (var tmp in tmpPaths)
                {
                    DeleteQuietly(tmp);
                }
            }
        }
    }

    /// <summary>
    ///     下载到临时文件并校验。成功时保留临时文件,失败 / 取消时删除临时文件并抛出异常。
    /// </summary>
    private async Task DownloadToTempAsync(FileDownloadRequest request, string tmpPath,
        DownloadConfiguration downloadOpt,
        Action<Func<FileDownloadState, FileDownloadState>, bool> update, CancellationToken ct)
    {
        DeleteQuietly(tmpPath);

        long totalBytes = 0;
        var cancelled = false;
        Exception? error = null;
        var success = false;

        try
        {
            // downloader 放在独立作用域内,保证校验文件长度前它已释放文件句柄
            {
                await using var downloader = new DownloadService(downloadOpt);

                downloader.DownloadStarted += (_, e) =>
                {
                    Interlocked.Exchange(ref totalBytes, e.TotalBytesToReceive);
                    update(s => s with
                    {
                        DownloadedBytes = 0,
                        TotalBytes = e.TotalBytesToReceive,
                        SpeedBytesPerSecond = 0,
                        Completed = false,
                    }, true);
                };
                downloader.DownloadProgressChanged += (_, e) =>
                {
                    Interlocked.Exchange(ref totalBytes, e.TotalBytesToReceive);
                    update(s => s with
                    {
                        DownloadedBytes = e.ReceivedBytesSize,
                        TotalBytes = e.TotalBytesToReceive,
                        SpeedBytesPerSecond = e.BytesPerSecondSpeed,
                        Completed = false,
                    }, false);
                };
                downloader.DownloadFileCompleted += (_, e) =>
                {
                    Exception? err = null;
                    if (e.Cancelled)
                    {
                        cancelled = true;
                        err = new OperationCanceledException(ct);
                    }
                    else if (e.Error != null)
                    {
                        error = e.Error;
                        err = e.Error;
                    }

                    update(s => s with { Completed = true, Error = err }, true);
                };

                await downloader.DownloadFileTaskAsync(request.FileUrl, tmpPath, ct);
            }

            // 库可能把取消 / 错误只通过事件上报,这里统一转成异常
            ct.ThrowIfCancellationRequested();
            if (cancelled)
            {
                throw new OperationCanceledException("Download was cancelled.");
            }

            if (error != null)
            {
                ExceptionDispatchInfo.Capture(error).Throw();
            }

            var info = new FileInfo(tmpPath);
            if (!info.Exists)
            {
                throw new FileNotFoundException("Downloaded file is missing.", tmpPath);
            }

            // 只检测截断(Content-Length 大于实际长度);开启自动解压时实际长度可能更大,不当作错误
            var expected = Interlocked.Read(ref totalBytes);
            if (expected > 0 && info.Length < expected)
            {
                throw new IOException($"Incomplete download: {info.Length}/{expected} bytes");
            }

            success = true;
        }
        finally
        {
            if (!success)
            {
                DeleteQuietly(tmpPath);
            }
        }
    }

    #endregion

    #region Internals

    private static void EnsureDirectory(string filePath)
    {
        var dir = Path.GetDirectoryName(Path.GetFullPath(filePath));
        if (!dir.IsNullOrEmpty())
        {
            Directory.CreateDirectory(dir!);
        }
    }

    private static void DeleteQuietly(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch
        {
            // Ignore
        }
    }

    /// <summary>
    ///     每次返回一个不拥有内层 handler 的包装,库内部 Dispose 它时不会连带释放共享的 Handler。
    /// </summary>
    private HttpMessageHandler GetHandler()
    {
        return new NonOwningHandler(Handler);
    }

    private sealed class NonOwningHandler(HttpMessageHandler inner) : DelegatingHandler(inner)
    {
        protected override void Dispose(bool disposing)
        {
            // 内层 handler 的生命周期由创建者管理
        }
    }

    public void Dispose()
    {
        if (!DisposeHandler)
        {
            return;
        }

        if (Handler is IDisposable disposableHandler)
        {
            disposableHandler.Dispose();
        }
    }

    #endregion
}
```

---

## 3. DownloadService.cs

```csharp
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace ServiceLib.Services;

/// <summary>
///     Download
/// </summary>
public class DownloadService : IDisposable
{
    private static readonly string _tag = "DownloadService";
    private static readonly TimeSpan SocksAttemptTimeout = TimeSpan.FromMilliseconds(500);

    private HttpMessageHandler _innerHandler;
    private HttpMessageHandler _handler;
    private readonly Lazy<DownloaderHelper> _downloaderHelper;
    private bool _handlerAssigned;
    private bool _disposed;

    public DownloadService()
    {
        UserAgent = BuildRandomUserAgent();
        // 默认使用全局共享的 DirectHandler,绝不会被本实例释放
        _innerHandler = HttpClientHelper.Instance.DirectHandler;
        _handler = new UserAgentHandler(_innerHandler, UserAgent);
        _downloaderHelper = new Lazy<DownloaderHelper>(() => new DownloaderHelper
        {
            Handler = Handler,
            DisposeHandler = false,
        });
    }

    /// <summary>
    ///     User-Agent sent by every request of this instance.
    /// </summary>
    public string UserAgent { get; }

    public HttpMessageHandler Handler
    {
        get => _handler;
        init
        {
            _innerHandler = value;
            _handler = new UserAgentHandler(value, UserAgent);
            _handlerAssigned = true;
        }
    }

    /// <summary>
    ///     为 true 且通过 Handler 显式传入了 handler 时,Dispose 才会释放该 handler。
    ///     默认使用的共享 DirectHandler 永远不会被释放。
    /// </summary>
    public bool DisposeHandler { get; init; } = false;

    public DownloaderHelper DownloaderHelper => _downloaderHelper.Value;

    public event EventHandler<UpdateResult>? UpdateCompleted;
    public event ErrorEventHandler? Error;

    #region Factory

    public static async Task<DownloadService> CreateDownloadServiceWithCheck(bool preferProxy = true,
        CancellationToken cancellationToken = default)
    {
        var webProxy = await CheckProxy(preferProxy, cancellationToken);
        var cookieContainer = new CookieContainer();
        if (webProxy is not null)
        {
            return new DownloadService
            {
                Handler = HttpClientHelper.CreateProxySocketsHttpHandler(webProxy, cookieContainer),
                DisposeHandler = true,
            };
        }

        if (preferProxy)
        {
            Logging.SaveLog($"{_tag}: local proxy is not available, falling back to direct connection.");
        }

        return new DownloadService
        {
            Handler = HttpClientHelper.CreateSocketsHttpHandler(false, cookieContainer),
            DisposeHandler = true,
        };
    }

    public static DownloadService CreateDownloadServiceWithFallback(bool preferProxy = true)
    {
        return new DownloadService
        {
            Handler = HttpClientHelper.Instance.CreateFallbackHandler(preferProxy, new()),
            DisposeHandler = true,
        };
    }

    #endregion

    #region Speed test

    /// <summary>
    ///     测速下载。进度 / 最终速度 / 错误信息都通过 updateFunc 按顺序回调(已 await,不会乱序也不丢最终值)。
    ///     cancellationToken 仅代表"用户取消",会抛出 OperationCanceledException;
    ///     maxDuration 到时视为正常结束。返回值保留以兼容旧调用方,恒为 0。
    /// </summary>
    public async Task<int> DownloadDataAsync(string url, Func<bool, string, Task> updateFunc,
        CancellationToken cancellationToken = default, TimeSpan? maxDuration = null)
    {
        try
        {
            await DownloaderHelper.DownloadDataAsync4Speed(
                url,
                msg => updateFunc(false, msg),
                maxDuration,
                cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            await updateFunc(false, ex.Message);
            if (ex.InnerException != null)
            {
                await updateFunc(false, ex.InnerException.Message);
            }
        }

        return 0;
    }

    #endregion

    #region File download

    /// <summary>
    ///     Downloads a file and reports progress through events.
    ///     成功返回 true;失败返回 false(同时触发 Error 事件);用户取消抛 OperationCanceledException。
    /// </summary>
    public async Task<bool> DownloadFileAsync(FileDownloadRequest request,
        CancellationToken cancellationToken = default)
    {
        try
        {
            RaiseUpdate(new UpdateResult(false, $"{ResUI.Downloading}   {request.FileUrl}"));
            await DownloaderHelper.DownloadFileAsync(request, OnProgress, cancellationToken);
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            ReportError(ex);
            return false;
        }

        void OnProgress(FileDownloadState state)
        {
            // 错误通过异常统一上报,这里只处理正常进度
            if (cancellationToken.IsCancellationRequested || state.Error != null)
            {
                return;
            }

            var speedText = $"{Utils.HumanFy((long)state.SpeedBytesPerSecond / 1024)}/s";
            var progressText = $"{Utils.HumanFy(state.DownloadedBytes / 1024)}/{Utils.HumanFy(state.TotalBytes / 1024)}";
            RaiseUpdate(new UpdateResult(state.Completed, $"{speedText} | {progressText}"));
        }
    }

    /// <summary>
    ///     全部成功返回 true;任一失败返回 false(同时触发 Error 事件,且不会留下部分更新的文件);
    ///     用户取消抛 OperationCanceledException。
    /// </summary>
    public async Task<bool> DownloadSmallFilesAsync(List<FileDownloadRequest> requests,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        if (requests.Count == 0)
        {
            return true;
        }

        try
        {
            RaiseUpdate(new UpdateResult(false, $"{ResUI.Downloading} 0/{requests.Count}"));
            await DownloaderHelper.DownloadSmallFilesAsync(requests, OnProgress, cancellationToken);
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            ReportError(ex);
            return false;
        }

        void OnProgress(ReadOnlyMemory<FileDownloadState> states)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            var span = states.Span;
            var successCount = 0;
            double totalSpeed = 0;
            long totalDownloadedBytes = 0;
            long totalTotalBytes = 0;
            List<string>? downloadingNames = null;

            foreach (ref readonly var item in span)
            {
                if (item.Error != null)
                {
                    continue; // 错误由 helper 抛出异常统一处理
                }

                if (item.Completed)
                {
                    successCount++;
                }
                else if (item.TotalBytes > 0)
                {
                    totalSpeed += item.SpeedBytesPerSecond;
                    totalDownloadedBytes += item.DownloadedBytes;
                    totalTotalBytes += item.TotalBytes;
                    downloadingNames ??= new List<string>(span.Length);
                    downloadingNames.Add(item.Request.FileName);
                }
            }

            var allSuccess = successCount == span.Length;
            var downloadingFileName = downloadingNames != null ? string.Join(", ", downloadingNames) : string.Empty;
            RaiseUpdate(new UpdateResult(allSuccess,
                $"{successCount}/{span.Length} | {Utils.HumanFy((long)totalSpeed / 1024)}/s {Utils.HumanFy(totalDownloadedBytes / 1024)}/{Utils.HumanFy(totalTotalBytes / 1024)} {downloadingFileName}"));
        }
    }

    #endregion

    #region Redirect

    /// <summary>
    ///     Returns the final URL after redirects have been followed, or null if no redirect happened
    ///     (or the request failed). Requires the handler to allow auto redirect (the default).
    ///     Only response headers are read, the body is never downloaded.
    /// </summary>
    public async Task<string?> GetFinalUrlAsync(string url, CancellationToken cancellationToken = default)
    {
        try
        {
            using var client = new HttpClient(Handler, false);
            using var response =
                await client.GetAsync(url, HttpCompletionOption.ResponseHeadersRead, cancellationToken);

            var finalUri = response.RequestMessage?.RequestUri;
            if (finalUri is not null && !Uri.Equals(new Uri(url), finalUri))
            {
                return finalUri.ToString();
            }

            var message = $"No redirect for {url}, status code: {(int)response.StatusCode}";
            Logging.SaveLog($"{_tag}: {message}");
            RaiseError(new Exception(message));
            return null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            ReportError(ex);
            return null;
        }
    }

    #endregion

    #region String download

    /// <summary>
    ///     先用 HttpClient,失败后降级到 Downloader 库。只有两条路径都失败才上报错误;
    ///     对 4xx 这类确定性失败不做降级重试。
    /// </summary>
    public async Task<string?> TryDownloadString(string url, CancellationToken cancellationToken = default)
    {
        List<Exception> errors = [];

        try
        {
            var result = await DownloadStringByHttpClientAsync(url, cancellationToken);
            if (result is not null)
            {
                // 空内容是合法响应,不再重复请求
                return result.IsNotEmpty() ? result : null;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            errors.Add(ex);
            if (IsDeterministicHttpFailure(ex))
            {
                ReportErrors(errors);
                return null;
            }
        }

        try
        {
            using var timeoutCts = CreateTimeoutCts(cancellationToken);
            var result = await DownloaderHelper.DownloadStringAsync(url, timeoutCts.Token);
            if (result.IsNotEmpty())
            {
                return result;
            }

            if (result is not null)
            {
                return null;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            errors.Add(ex);
        }

        ReportErrors(errors);
        return null;
    }

    private async Task<string?> DownloadStringByHttpClientAsync(string url, CancellationToken cancellationToken)
    {
        using var client = new HttpClient(Handler, false);
        client.Timeout = Timeout.InfiniteTimeSpan;

        var uri = new Uri(url);
        if (uri.UserInfo.IsNotEmpty())
        {
            client.DefaultRequestHeaders.Authorization =
                new System.Net.Http.Headers.AuthenticationHeaderValue("Basic", DownloaderHelper.EncodeUserInfo(uri));
        }

        using var timeoutCts = CreateTimeoutCts(cancellationToken);
        return await client.GetStringAsync(url, timeoutCts.Token);
    }

    private static CancellationTokenSource CreateTimeoutCts(CancellationToken cancellationToken)
    {
        var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(Global.ProxyFetch);
        return cts;
    }

    private static bool IsDeterministicHttpFailure(Exception ex)
    {
        return ex is HttpRequestException
        {
            StatusCode: >= HttpStatusCode.BadRequest and < HttpStatusCode.InternalServerError
            and not HttpStatusCode.RequestTimeout and not HttpStatusCode.TooManyRequests
        };
    }

    #endregion

    #region Proxy check

    /// <summary>
    ///     Creates local SOCKS proxy when proxy switch is enabled.
    /// </summary>
    public static async Task<WebProxy?> CheckProxy(bool blProxy, CancellationToken cancellationToken = default)
    {
        if (!blProxy)
        {
            return null;
        }

        var port = AppManager.Instance.GetLocalPort(EInboundProtocol.socks);
        if (!await SocksPortCheck(Global.Loopback, port, cancellationToken))
        {
            return null;
        }

        return new WebProxy($"socks5://{Global.Loopback}:{port}");
    }

    /// <summary>
    ///     发送 SOCKS5 握手确认代理真正可用。所有失败路径统一退避 50ms,不会热循环;
    ///     单次尝试超时 500ms;调用方取消时抛 OperationCanceledException。
    /// </summary>
    private static async Task<bool> SocksPortCheck(string ip, int port, CancellationToken cancellationToken = default)
    {
        using var rootTimeoutCts = new CancellationTokenSource(Global.LocalFetch);
        using var rootCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, rootTimeoutCts.Token);
        var rootToken = rootCts.Token;

        // SOCKS5 client greeting: VER=5, NMETHODS=1, METHOD=0x00 (no auth)
        ReadOnlyMemory<byte> greeting = new byte[] { 0x05, 0x01, 0x00 };
        var buf = new byte[2];

        while (!rootToken.IsCancellationRequested)
        {
            try
            {
                using var tcp = new TcpClient();
                using var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(rootToken);
                attemptCts.CancelAfter(SocksAttemptTimeout);
                var attemptToken = attemptCts.Token;

                await tcp.ConnectAsync(ip, port, attemptToken);
                var stream = tcp.GetStream();
                await stream.WriteAsync(greeting, attemptToken);
                var read = await stream.ReadAtLeastAsync(buf.AsMemory(0, 2), 2, false, attemptToken);

                // Server selection: VER=5, METHOD=0x00 — proxy is fully ready and needs no auth
                if (read == 2 && buf[0] == 0x05)
                {
                    if (buf[1] == 0x00)
                    {
                        return true;
                    }

                    Logging.SaveLog($"SocksPortCheck proxy port {port} requires authentication (method {buf[1]:X2}).");
                    return false;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (OperationCanceledException)
            {
                // 单次尝试超时或整体超时,由循环条件决定是否继续
            }
            catch
            {
                // 连接被拒绝 / 重置等:代理尚未就绪,稍后重试
            }

            // 所有失败路径统一退避
            try
            {
                await Task.Delay(50, rootToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        cancellationToken.ThrowIfCancellationRequested();
        Logging.SaveLog($"SocksPortCheck Timeout waiting for proxy port {port} to be ready.");
        return false;
    }

    #endregion

    #region Events

    private void RaiseUpdate(UpdateResult result)
    {
        try
        {
            UpdateCompleted?.Invoke(this, result);
        }
        catch (Exception ex)
        {
            Logging.SaveLog(_tag, ex);
        }
    }

    private void RaiseError(Exception ex)
    {
        try
        {
            Error?.Invoke(this, new ErrorEventArgs(ex));
        }
        catch (Exception handlerEx)
        {
            Logging.SaveLog(_tag, handlerEx);
        }
    }

    private void ReportError(Exception ex)
    {
        Logging.SaveLog(_tag, ex);
        RaiseError(ex);
        if (ex.InnerException != null)
        {
            RaiseError(ex.InnerException);
        }
    }

    private void ReportErrors(IEnumerable<Exception> errors)
    {
        foreach (var ex in errors)
        {
            ReportError(ex);
        }
    }

    #endregion

    #region User-Agent

    private const string UaConsonants = "bcdfghjklmnpqrstvwxz";
    private const string UaVowels = "aeiou";

    // 每个实例使用一个随机 UA(原有设计,保持不变)。
    // 注意:若订阅服务端按 UA 区分输出格式,内容可能不稳定。
    private static string BuildRandomUserAgent()
    {
        var syllables = Random.Shared.Next(2, 4);
        var name = new StringBuilder(16);
        for (var i = 0; i < syllables; i++)
        {
            name.Append(UaConsonants[Random.Shared.Next(UaConsonants.Length)]);
            name.Append(UaVowels[Random.Shared.Next(UaVowels.Length)]);
            if (Random.Shared.Next(3) == 0)
            {
                name.Append(UaConsonants[Random.Shared.Next(UaConsonants.Length)]);
            }
        }

        name[0] = char.ToUpperInvariant(name[0]);
        return $"{name}/{Random.Shared.Next(1, 10)}.{Random.Shared.Next(0, 20)}.{Random.Shared.Next(0, 100)}";
    }

    /// <summary>
    ///     Replaces the User-Agent of the outgoing request, independently of whatever the inner
    ///     client or downloader set (e.g. Downloader puts its own UA into DefaultRequestHeaders).
    ///     不拥有内层 handler:自身被 Dispose(包括被第三方库 Dispose)时不会连带释放内层 / 全局共享的 handler。
    /// </summary>
    private sealed class UserAgentHandler(HttpMessageHandler inner, string userAgent) : DelegatingHandler(inner)
    {
        protected override HttpResponseMessage Send(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            ApplyUserAgent(request);
            return base.Send(request, cancellationToken);
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            ApplyUserAgent(request);
            return base.SendAsync(request, cancellationToken);
        }

        private void ApplyUserAgent(HttpRequestMessage request)
        {
            request.Headers.Remove("User-Agent");
            request.Headers.TryAddWithoutValidation("User-Agent", userAgent);
        }

        protected override void Dispose(bool disposing)
        {
            // 内层 handler 由 DownloadService 按 DisposeHandler 显式管理
        }
    }

    #endregion

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        // 只有显式传入 handler 且声明拥有它时才释放;默认的共享 DirectHandler 永远不释放
        if (!DisposeHandler || !_handlerAssigned)
        {
            return;
        }

        _handler.Dispose();
        _innerHandler.Dispose();
    }
}
