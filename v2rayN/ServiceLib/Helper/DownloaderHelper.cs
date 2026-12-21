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

    public HttpMessageHandler Handler { get; init; } =
        HttpClientHelper.Instance.DirectHandler;

    public bool DisposeHandler { get; init; } = false;

    /// <summary>
    /// URL 中的 user:pass 是百分号编码的，先解码，再按 UTF-8 做 Base64（Basic 认证）。
    /// </summary>
    public static string EncodeUserInfo(Uri uri)
    {
        return Convert.ToBase64String(
            Encoding.UTF8.GetBytes(Uri.UnescapeDataString(uri.UserInfo)));
    }

    #region String

    public async Task<string?> DownloadStringAsync(
        string url,
        CancellationToken cancellationToken = default)
    {
        if (url.IsNullOrEmpty())
        {
            return null;
        }

        var headers = new WebHeaderCollection();
        var uri = new Uri(url);

        if (uri.UserInfo.IsNotEmpty())
        {
            headers.Add(
                HttpRequestHeader.Authorization,
                "Basic " + EncodeUserInfo(uri));
        }

        var downloadOpt = new DownloadConfiguration
        {
            MaxTryAgainOnFailure = 2,
            RequestConfiguration = new RequestConfiguration
            {
                Headers = headers,
            },
            CustomHttpMessageHandlerFactory = GetHandler,
        };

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

        await using var stream =
            await downloader.DownloadFileTaskAsync(url, cancellationToken);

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

    private const int SpeedBufferSize = 64 * 1024;
    private const int SpeedWarmupMs = 500;
    private const int SpeedSampleIntervalMs = 250;
    private const int SpeedReportIntervalMs = 500;
    private const int SpeedWindowMs = 2000;
    private const int SpeedMinSampleMs = 1000;

    /// <summary>
    /// 流式读取并丢弃数据，不落内存、不重试。
    ///
    /// 收到首个数据块后开始计时，预热后按最近约 2 秒的下载量计算速度。
    /// maxDuration 到时正常结束；用户取消时抛出 OperationCanceledException。
    /// </summary>
    public async Task DownloadDataAsync4Speed(
        string url,
        Func<string, Task> onProgress,
        TimeSpan? maxDuration = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(url);
        ArgumentNullException.ThrowIfNull(onProgress);

        using var limitCts =
            CancellationTokenSource.CreateLinkedTokenSource(ct);

        if (maxDuration is { } duration && duration > TimeSpan.Zero)
        {
            limitCts.CancelAfter(duration);
        }

        var limitToken = limitCts.Token;

        using var client = new HttpClient(Handler, false)
        {
            Timeout = Timeout.InfiniteTimeSpan,
        };

        // 请求未压缩数据，避免把解压后的数据量当成网络下载量。
        client.DefaultRequestHeaders.AcceptEncoding.ParseAdd("identity");

        var buffer = ArrayPool<byte>.Shared.Rent(SpeedBufferSize);

        try
        {
            using var response = await client.GetAsync(
                url,
                HttpCompletionOption.ResponseHeadersRead,
                limitToken);

            response.EnsureSuccessStatusCode();

            await using var stream =
                await response.Content.ReadAsStreamAsync(limitToken);

            // 连接和等待首字节时间不计入测速。
            var firstRead = await stream.ReadAsync(
                buffer.AsMemory(0, SpeedBufferSize),
                limitToken);

            if (firstRead <= 0)
            {
                throw new IOException("Speed test returned no data.");
            }

            using var stopwatch = Stopwatch.StartNew();

            long totalBytes = 0;
            var samples = new Queue<(long Milliseconds, long Bytes)>();
            var warmedUp = false;
            var lastReportMs = 0L;
            double? finalSpeed = null;

            async Task ReadLoopAsync()
            {
                while (true)
                {
                    var count = await stream.ReadAsync(
                        buffer.AsMemory(0, SpeedBufferSize),
                        limitToken).ConfigureAwait(false);

                    if (count <= 0)
                    {
                        return;
                    }

                    Interlocked.Add(ref totalBytes, count);
                }
            }

            double? SampleSpeed()
            {
                var now = stopwatch.ElapsedMilliseconds;
                var bytes = Interlocked.Read(ref totalBytes);

                // 预热阶段不参与测速。
                if (now < SpeedWarmupMs)
                {
                    return null;
                }

                // 预热结束时建立统计基准。
                if (!warmedUp)
                {
                    warmedUp = true;
                    samples.Enqueue((now, bytes));
                    return null;
                }

                samples.Enqueue((now, bytes));

                // 移除滑动窗口外的采样点，同时保留窗口边界基准。
                while (samples.Count >= 2 &&
                       samples.ElementAt(1).Milliseconds <= now - SpeedWindowMs)
                {
                    samples.Dequeue();
                }

                var oldest = samples.Peek();
                var elapsedMs = now - oldest.Milliseconds;

                // 采样时间太短时不输出速度，避免短时间数据造成虚高。
                if (elapsedMs < SpeedMinSampleMs)
                {
                    return null;
                }

                var bytesInWindow = bytes - oldest.Bytes;

                // 十进制 MB/s：bytes / milliseconds / 1000。
                return bytesInWindow / (double)elapsedMs / 1000d;
            }

            using var timer = new PeriodicTimer(
                TimeSpan.FromMilliseconds(SpeedSampleIntervalMs));

            var readTask = ReadLoopAsync();

            try
            {
                while (!readTask.IsCompleted)
                {
                    var tickTask =
                        timer.WaitForNextTickAsync(limitToken).AsTask();

                    var completed = await Task.WhenAny(readTask, tickTask);

                    if (completed == readTask)
                    {
                        break;
                    }

                    if (!await tickTask)
                    {
                        break;
                    }

                    var speed = SampleSpeed();

                    if (speed is not double currentSpeed)
                    {
                        continue;
                    }

                    finalSpeed = currentSpeed;

                    var now = stopwatch.ElapsedMilliseconds;

                    if (now - lastReportMs >= SpeedReportIntervalMs)
                    {
                        lastReportMs = now;
                        await onProgress(FormatSpeed(currentSpeed));
                    }
                }
            }
            catch (OperationCanceledException)
                when (limitToken.IsCancellationRequested)
            {
                // 用户取消和测速时长到期在后面分别处理。
            }
            finally
            {
                // 如果回调异常导致统计循环提前结束，停止读取后再归还缓冲区。
                if (!readTask.IsCompleted &&
                    !limitToken.IsCancellationRequested)
                {
                    limitCts.Cancel();
                }

                try
                {
                    await readTask;
                }
                catch (OperationCanceledException)
                    when (limitToken.IsCancellationRequested)
                {
                    // 正常取消或测速时长到期。
                }
            }

            ct.ThrowIfCancellationRequested();

            // 结束时计算一次最终速度。
            var latestSpeed = SampleSpeed();

            if (latestSpeed.HasValue)
            {
                finalSpeed = latestSpeed.Value;
            }

            if (finalSpeed.HasValue)
            {
                await onProgress(FormatSpeed(finalSpeed.Value));
                return;
            }

            if (limitToken.IsCancellationRequested)
            {
                throw new TimeoutException(
                    "Speed test timed out before enough data was sampled.");
            }

            throw new IOException(
                "Speed test duration was too short for a reliable result.");
        }
        catch (OperationCanceledException)
            when (ct.IsCancellationRequested)
        {
            throw;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static string FormatSpeed(double speed)
    {
        return Math.Max(0d, speed)
            .ToString("0.0", CultureInfo.InvariantCulture);
    }

    #endregion

    #region File

    /// <summary>
    /// 下载单个文件：先写 .part 临时文件，校验通过后替换目标文件。
    /// 失败或取消会抛出异常，并保留旧文件。
    /// </summary>
    public async Task DownloadFileAsync(
        FileDownloadRequest request,
        Action<FileDownloadState> onProgress,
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
            MinimumChunkSize = 2 * 1024 * 1024,
            MinimumSizeOfChunking = 4 * 1024 * 1024,
            CustomHttpMessageHandlerFactory = GetHandler,
        };

        var gate = new Lock();
        var state = new FileDownloadState { Request = request };
        var lastNotify = 0L;

        void Update(
            Func<FileDownloadState, FileDownloadState> mutate,
            bool force)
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

        await DownloadToTempAsync(
            request,
            tmpPath,
            downloadOpt,
            (mutate, force) => Update(mutate, force),
            cancellationToken);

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
    /// 批量下载小文件。全部成功后替换目标文件；
    /// 任一失败则取消其他下载并抛出首个错误。
    /// </summary>
    public async Task DownloadSmallFilesAsync(
        List<FileDownloadRequest> requests,
        Action<ReadOnlyMemory<FileDownloadState>> onProgress,
        CancellationToken cancellationToken = default)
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
            states[i] = new FileDownloadState
            {
                Request = requests[i],
            };

            EnsureDirectory(requests[i].FilePath);
            tmpPaths[i] = requests[i].FilePath + ".part";
        }

        var gate = new Lock();
        var lastNotify = 0L;

        void Update(
            int index,
            Func<FileDownloadState, FileDownloadState> mutate,
            bool force)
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

                // 传快照，消费方拿到的不会被并发修改。
                onProgress(states.ToArray());
            }
        }

        using var failCts =
            CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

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
                await Parallel.ForEachAsync(
                    Enumerable.Range(0, requests.Count),
                    parallelOptions,
                    async (index, token) =>
                    {
                        try
                        {
                            var downloadOpt = new DownloadConfiguration
                            {
                                CustomHttpMessageHandlerFactory = GetHandler,
                            };

                            await DownloadToTempAsync(
                                requests[index],
                                tmpPaths[index],
                                downloadOpt,
                                (mutate, force) =>
                                    Update(index, mutate, force),
                                token);
                        }
                        catch (OperationCanceledException)
                            when (cancellationToken.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch (OperationCanceledException)
                            when (failCts.IsCancellationRequested)
                        {
                            // 被其他文件的失败连带取消。
                        }
                        catch (Exception ex)
                        {
                            if (Interlocked.CompareExchange(
                                    ref firstError,
                                    ex,
                                    null) == null)
                            {
                                failCts.Cancel();
                            }
                        }
                    });
            }
            catch (OperationCanceledException)
                when (!cancellationToken.IsCancellationRequested &&
                      firstError != null)
            {
                // 内部取消，真正原因保存在 firstError。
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
    /// 下载到临时文件并校验。成功时保留临时文件；
    /// 失败或取消时删除临时文件并抛出异常。
    /// </summary>
    private async Task DownloadToTempAsync(
        FileDownloadRequest request,
        string tmpPath,
        DownloadConfiguration downloadOpt,
        Action<Func<FileDownloadState, FileDownloadState>, bool> update,
        CancellationToken ct)
    {
        DeleteQuietly(tmpPath);

        long totalBytes = 0;
        var cancelled = false;
        Exception? error = null;
        var success = false;

        try
        {
            // 先释放 downloader，再检查临时文件长度。
            {
                await using var downloader =
                    new DownloadService(downloadOpt);

                downloader.DownloadStarted += (_, e) =>
                {
                    Interlocked.Exchange(
                        ref totalBytes,
                        e.TotalBytesToReceive);

                    update(
                        state => state with
                        {
                            DownloadedBytes = 0,
                            TotalBytes = e.TotalBytesToReceive,
                            SpeedBytesPerSecond = 0,
                            Completed = false,
                        },
                        true);
                };

                downloader.DownloadProgressChanged += (_, e) =>
                {
                    Interlocked.Exchange(
                        ref totalBytes,
                        e.TotalBytesToReceive);

                    update(
                        state => state with
                        {
                            DownloadedBytes = e.ReceivedBytesSize,
                            TotalBytes = e.TotalBytesToReceive,
                            SpeedBytesPerSecond = e.BytesPerSecondSpeed,
                            Completed = false,
                        },
                        false);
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

                    update(
                        state => state with
                        {
                            Completed = true,
                            Error = err,
                        },
                        true);
                };

                await downloader.DownloadFileTaskAsync(
                    request.FileUrl,
                    tmpPath,
                    ct);
            }

            ct.ThrowIfCancellationRequested();

            if (cancelled)
            {
                throw new OperationCanceledException(
                    "Download was cancelled.");
            }

            if (error != null)
            {
                ExceptionDispatchInfo.Capture(error).Throw();
            }

            var info = new FileInfo(tmpPath);

            if (!info.Exists)
            {
                throw new FileNotFoundException(
                    "Downloaded file is missing.",
                    tmpPath);
            }

            // 只检测截断。自动解压时实际长度可能更大。
            var expected = Interlocked.Read(ref totalBytes);

            if (expected > 0 && info.Length < expected)
            {
                throw new IOException(
                    $"Incomplete download: {info.Length}/{expected} bytes");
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
            // Ignore.
        }
    }

    /// <summary>
    /// 每次返回一个不拥有内层 handler 的包装器；
    /// 库内部 Dispose 包装器时不会连带释放共享 Handler。
    /// </summary>
    private HttpMessageHandler GetHandler()
    {
        return new NonOwningHandler(Handler);
    }

    private sealed class NonOwningHandler(HttpMessageHandler inner)
        : DelegatingHandler(inner)
    {
        protected override void Dispose(bool disposing)
        {
            // 内层 Handler 的生命周期由创建者管理。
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
