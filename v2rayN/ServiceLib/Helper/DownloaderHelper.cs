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
