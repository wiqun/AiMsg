using System.Diagnostics;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using TL.Hauler;

namespace TL.AiHauler.Client;

internal sealed record AiDbPipeRecvMsg : TransPipeRecvMsg
{
    public string AppId { get; }
    public override string MsgKey { get; }
    public override ReadOnlyMemory<byte> MsgData { get; }
    public MsgStatus MsgStatus { get; }
    public int DeliveryCount { get; }
    public int PartIndex { get; }

    public AiDbPipeRecvMsg(string appId, string msgKey, ReadOnlyMemory<byte> msgData, MsgStatus status, int deliveryCount, int partIndex)
    {
        AppId = appId;
        MsgKey = msgKey;
        MsgData = msgData;
        MsgStatus = status;
        DeliveryCount = deliveryCount;
        PartIndex = partIndex;
    }
}

public sealed record AiHaulerStats(
    ulong TotalEnqueued,
    ulong TotalDedupSkipped,
    ulong TotalReceived,
    ulong TotalDeleted,
    ulong TotalReconsumed,
    ulong TotalDeadLettered,
    ulong TotalFencedRejects,
    ulong TotalTxCreated,
    ulong TotalTxTimedOut,
    ulong TotalTxDeleted,
    ulong TotalRangeGcRuns,
    ulong AidbSstBytes,
    ulong AidbMemtableBytes,
    int AidbL0Files);

/// <summary>
/// 基于 wiqun/AiDb 的 ITransPipe 零侵入适配器实现。
/// 生产环境通过 demo/proto/aihauler.proto 走 gRPC HTTP/2 多路复用，
/// 本 Demo 采用持久 Keep-Alive HTTP/1.1 连接池，开箱即跑无需外部 NuGet。
/// </summary>
public sealed class AiDbTransPipe : IBatchTransPipe, IDisposable
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true
    };

    private readonly HttpClient _http;

    public AiDbTransPipe(string baseUrl)
    {
        var handler = new SocketsHttpHandler
        {
            PooledConnectionLifetime = TimeSpan.FromMinutes(10),
            MaxConnectionsPerServer = 64
        };
        _http = new HttpClient(handler)
        {
            BaseAddress = new Uri(baseUrl),
            Timeout = TimeSpan.FromSeconds(30)
        };
    }

    private async Task<HttpResponseMessage> PostJsonAsync<T>(string path, T payload, CancellationToken ct = default)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(payload, JsonOpts);
        using var content = new ByteArrayContent(bytes);
        content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/json");
        return await _http.PostAsync(path, content, ct).ConfigureAwait(false);
    }

    public async Task<bool> SendMessage(PrepairSendMsg msg, TimeSpan delay)
    {
        var req = new
        {
            toAppId = msg.ToAppId,
            msgKey = msg.MsgKey,
            msgDataB64 = Convert.ToBase64String(msg.MsgData.Span),
            delayMs = (long)Math.Max(0, delay.TotalMilliseconds),
            traceB64 = SerializeTrace(Activity.Current?.Context)
        };
        using var resp = await PostJsonAsync("/v1/messages/send", req).ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
        var body = await resp.Content.ReadFromJsonAsync<SendRespDto>(JsonOpts).ConfigureAwait(false);
        return body!.Created;
    }

    public async Task<bool[]> SendMessagesBatch(IReadOnlyList<(PrepairSendMsg Msg, TimeSpan Delay)> msgs)
    {
        var traceB64 = SerializeTrace(Activity.Current?.Context);
        var req = new
        {
            messages = msgs.Select(x => new
            {
                toAppId = x.Msg.ToAppId,
                msgKey = x.Msg.MsgKey,
                msgDataB64 = Convert.ToBase64String(x.Msg.MsgData.Span),
                delayMs = (long)Math.Max(0, x.Delay.TotalMilliseconds),
                traceB64
            }).ToArray()
        };
        using var resp = await PostJsonAsync("/v1/messages/send-batch", req).ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
        var body = await resp.Content.ReadFromJsonAsync<SendBatchRespDto>(JsonOpts).ConfigureAwait(false);
        return body!.Created;
    }

    public Task<RecvMsgWithTrace[]> ReceiveMessages(string appId, int maxCount, CancellationToken cancellationToken = default) =>
        ReceiveInternal("/v1/messages/receive", appId, maxCount, 0, cancellationToken);

    public Task<RecvMsgWithTrace[]> ReceiveMessagesLongPoll(string appId, int maxCount, TimeSpan waitTimeout, CancellationToken cancellationToken = default) =>
        ReceiveInternal("/v1/messages/receive", appId, maxCount, (long)waitTimeout.TotalMilliseconds, cancellationToken);

    public Task<RecvMsgWithTrace[]> ReceiveDeadMessages(string appId, int maxCount, CancellationToken cancellationToken = default) =>
        ReceiveInternal("/v1/messages/receive-dead", appId, maxCount, 0, cancellationToken);

    public Task<RecvMsgWithTrace[]> ReceiveTimeoutTransactions(string appId, int maxCount, CancellationToken cancellationToken = default) =>
        ReceiveInternal("/v1/transactions/receive-timeout", appId, maxCount, 0, cancellationToken);

    public Task<RecvMsgWithTrace[]> ReceiveTimeoutTransactionsLongPoll(string appId, int maxCount, TimeSpan waitTimeout, CancellationToken cancellationToken = default) =>
        ReceiveInternal("/v1/transactions/receive-timeout", appId, maxCount, (long)waitTimeout.TotalMilliseconds, cancellationToken);

    private async Task<RecvMsgWithTrace[]> ReceiveInternal(string endpoint, string appId, int maxCount, long waitMs, CancellationToken ct)
    {
        var req = new { appId, maxCount, waitTimeoutMs = waitMs };
        using var resp = await PostJsonAsync(endpoint, req, ct).ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
        var body = await resp.Content.ReadFromJsonAsync<ReceiveRespDto>(JsonOpts, ct).ConfigureAwait(false);
        return body!.Messages.Select(m => new RecvMsgWithTrace
        {
            RecvMsg = new AiDbPipeRecvMsg(
                m.AppId,
                m.MsgKey,
                Convert.FromBase64String(m.MsgDataB64),
                m.Status == 2 ? MsgStatus.Dead : MsgStatus.Normal,
                m.DeliveryCount,
                m.PartIndex),
            ParentContext = TryDeserializeTrace(m.TraceB64)
        }).ToArray();
    }

    public async Task DeleteMessages(IEnumerable<TransPipeRecvMsg> msgs)
    {
        var list = msgs.Cast<AiDbPipeRecvMsg>().ToArray();
        if (list.Length == 0) return;

        var req = new
        {
            items = list.Select(m => new { appId = m.AppId, msgKey = m.MsgKey, deliveryCount = m.DeliveryCount }).ToArray()
        };
        using var resp = await PostJsonAsync("/v1/messages/delete", req).ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
        var body = await resp.Content.ReadFromJsonAsync<IntResultsDto>(JsonOpts).ConfigureAwait(false);

        var fenced = new List<string>();
        for (int i = 0; i < list.Length; i++)
        {
            if (body!.Results[i] == -1) fenced.Add(list[i].MsgKey);
        }
        if (fenced.Count > 0)
            throw new InvalidOperationException($"删除时消息({string.Join(',', fenced)})正被其他消费者持有(dc租约代际不匹配),已拒绝删除");
    }

    public async Task ReconsumeMessage(TransPipeRecvMsg msg)
    {
        var m = (AiDbPipeRecvMsg)msg;
        var req = new { appId = m.AppId, msgKey = m.MsgKey, deliveryCount = m.DeliveryCount };
        using var resp = await PostJsonAsync("/v1/messages/reconsume", req).ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
        var body = await resp.Content.ReadFromJsonAsync<ReconsumeRespDto>(JsonOpts).ConfigureAwait(false);
        if (body!.Result == -1)
            throw new InvalidOperationException($"重新消费时消息(MsgKey:{m.MsgKey})正被别人消费中(dc={m.DeliveryCount}已过期)");
    }

    public async Task<TransPipeRecvMsg> CreateTransaction(string appId, string id, ReadOnlyMemory<byte> dbData)
    {
        var req = new
        {
            appId,
            id,
            dbDataB64 = Convert.ToBase64String(dbData.Span),
            traceB64 = SerializeTrace(Activity.Current?.Context)
        };
        using var resp = await PostJsonAsync("/v1/transactions/create", req).ConfigureAwait(false);
        if (!resp.IsSuccessStatusCode)
        {
            var err = await resp.Content.ReadAsStringAsync().ConfigureAwait(false);
            throw new InvalidOperationException($"创建事务失败: {err}");
        }
        var body = await resp.Content.ReadFromJsonAsync<CreateTxRespDto>(JsonOpts).ConfigureAwait(false);
        return new AiDbPipeRecvMsg(appId, id, dbData, MsgStatus.Normal, 0, body!.PartIndex);
    }

    public async Task DeleteTransactions(IEnumerable<TransPipeRecvMsg> transes)
    {
        var list = transes.Cast<AiDbPipeRecvMsg>().ToArray();
        if (list.Length == 0) return;

        var req = new
        {
            items = list.Select(t => new { appId = t.AppId, id = t.MsgKey }).ToArray()
        };
        using var resp = await PostJsonAsync("/v1/transactions/delete", req).ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
    }

    public async Task Clear(string appId)
    {
        using var resp = await PostJsonAsync("/v1/clear", new { appId }).ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
    }

    // 测试辅助方法: 推进服务端虚拟时钟 / 查询状态 / 观测统计
    public async Task AdvanceServerClockAsync(TimeSpan delta)
    {
        using var resp = await PostJsonAsync("/v1/clock/advance", new { deltaMs = (long)delta.TotalMilliseconds }).ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
    }

    public async Task ResetServerClockAsync()
    {
        using var resp = await _http.PostAsync("/v1/clock/reset", new ByteArrayContent([])).ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
    }

    public async Task<(MsgStatus Status, int DeliveryCount)?> GrabMessageAsync(string appId, string msgKey)
    {
        using var resp = await PostJsonAsync("/v1/messages/grab", new { appId, msgKey }).ConfigureAwait(false);
        resp.EnsureSuccessStatusCode();
        var text = await resp.Content.ReadAsStringAsync().ConfigureAwait(false);
        if (text == "null") return null;
        var dto = JsonSerializer.Deserialize<RecvMsgDto>(text, JsonOpts)!;
        return (dto.Status == 2 ? MsgStatus.Dead : MsgStatus.Normal, dto.DeliveryCount);
    }

    public async Task<AiHaulerStats> GetStatsAsync()
    {
        return (await _http.GetFromJsonAsync<AiHaulerStats>("/v1/stats", JsonOpts).ConfigureAwait(false))!;
    }

    private static string SerializeTrace(ActivityContext? ctx)
    {
        if (ctx is not { } c || c == default) return "";
        var traceParent = $"00-{c.TraceId}-{c.SpanId}-{(c.TraceFlags.HasFlag(ActivityTraceFlags.Recorded) ? "01" : "00")}";
        return Convert.ToBase64String(Encoding.UTF8.GetBytes(traceParent));
    }

    private static ActivityContext? TryDeserializeTrace(string b64)
    {
        if (string.IsNullOrEmpty(b64)) return null;
        var str = Encoding.UTF8.GetString(Convert.FromBase64String(b64));
        return ActivityContext.TryParse(str, null, out var parsed) ? parsed : null;
    }

    public void Dispose() => _http.Dispose();

    private sealed record SendRespDto(bool Created);
    private sealed record SendBatchRespDto(bool[] Created);
    private sealed record ReceiveRespDto(RecvMsgDto[] Messages);
    private sealed record RecvMsgDto(string AppId, string MsgKey, string MsgDataB64, byte Status, int DeliveryCount, int PartIndex, string TraceB64);
    private sealed record IntResultsDto(int[] Results);
    private sealed record ReconsumeRespDto(int Result, byte NextStatus, long NextReadyAtMs);
    private sealed record CreateTxRespDto(string AppId, string Id, int PartIndex);
}
