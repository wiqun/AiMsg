using System.Text.Json;
using TL.Hauler;

namespace TL.PipeQueue;

/// <summary>
/// 业务消息接口 (与 TL.SysRun.IQueueMsg 对齐)
/// </summary>
public interface IQueueMsg
{
    string MsgId { get; }
    string ToAppId { get; }
}

public abstract class BaseQueueMsg : IQueueMsg
{
    private static long _seq = 100000;
    public string MsgId { get; set; } = NewMsgId();
    public abstract string ToAppId { get; }
    public static string NewMsgId() => $"{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}{Interlocked.Increment(ref _seq):D6}";
}

public enum PipeTransRecordType { SendLog, Receive }
public enum PipeTransDatabaseType { Mongo = 1, MySql = 2, RedisJson = 3, TimeSeq = 4, Columnar = 5 }

public sealed record TransRecord(string DbId, string DbJson, long LastTime);

/// <summary>
/// 业务事务数据库接口 (与 TL.PipeQueue/Source/IPipeTransDatabase.cs 100% 语义一致)
/// 关键第一性原理不变量: TransRecord 必须与业务数据表处于同一个本地数据库 ACID 事务中!
/// </summary>
public interface IPipeTransDatabase
{
    PipeTransDatabaseType PipeTransDatabaseType { get; }
    Task<TransRecord?> GetTransRecord(PipeTransRecordType type, string dbId, int zone, string part);
    Task LocalTransactionAddTransRecord(PipeTransRecordType type, TransRecord? record, Func<Task> onLocalTranAsync, int zone, string part);
    Task UpdateRecord(PipeTransRecordType type, TransRecord record, int zone, string part);
    Task DeleteRecord(PipeTransRecordType type, string dbId, int zone, string part);
}

public sealed record PipeEnvelope(string MsgId, string FromAppId, string ToAppId, string MsgName, string MsgJson);
public sealed record TransLogStub(PipeTransDatabaseType DatabaseType, string DbId, int Zone, string Part);
public sealed record PreProcessResult(object Dto, IList<IQueueMsg> NextMessages);

public sealed record TransactionInfo(
    Type QueueMsgType,
    Func<IQueueMsg, IPipeTransDatabase>? GetDatabase,
    Func<IQueueMsg, Task<int>>? GetZone,
    Func<IQueueMsg, Task<string>>? GetPart,
    Func<IQueueMsg, int, Task<PreProcessResult?>>? PreProcess,
    Func<IQueueMsg, object, int, Task>? TransProcess,
    Func<IQueueMsg, Task>? Process);

public interface IPipeQueueSender
{
    Task SendNoTransMsgs(ICollection<IQueueMsg> msgs);
    Task<string> LocalTransactionSendTranMsgs(
        IPipeTransDatabase database,
        ICollection<IQueueMsg> sendMsgs,
        Func<Task> onLocalTranAsync,
        int zone,
        string part);
}

/// <summary>
/// 完整复刻 TL.PipeQueue/Source/Core/PipeQueueSender.cs 的分布式事务发送状态机
/// </summary>
public sealed class PipeQueueSender : IPipeQueueSender
{
    private readonly string _appId;
    private readonly ITransPipe _pipe;

    /// <summary>故障注入开关: 模拟本地 DB 提交后、SendMessage 前进程宕机</summary>
    public bool SimulateCrashAfterLocalCommit { get; set; }

    public long TotalSentDirectCount;
    public long TotalSentTransCount;

    public PipeQueueSender(string appId, ITransPipe pipe)
    {
        _appId = appId;
        _pipe = pipe;
    }

    public async Task SendNoTransMsgs(ICollection<IQueueMsg> msgs)
    {
        var envelopes = msgs.Select(m => ToEnvelope(_appId, m)).ToArray();
        await SendEnvelopesAsync(_pipe, envelopes).ConfigureAwait(false);
        Interlocked.Add(ref TotalSentDirectCount, envelopes.Length);
    }

    public async Task<string> LocalTransactionSendTranMsgs(
        IPipeTransDatabase database,
        ICollection<IQueueMsg> sendMsgs,
        Func<Task> onLocalTranAsync,
        int zone,
        string part)
    {
        if (sendMsgs.Count == 0)
        {
            await database.LocalTransactionAddTransRecord(PipeTransRecordType.SendLog, null, onLocalTranAsync, zone, part).ConfigureAwait(false);
            return "";
        }

        var envelopes = sendMsgs.Select(m => ToEnvelope(_appId, m)).ToArray();
        var dbId = BaseQueueMsg.NewMsgId();
        var stubBytes = JsonSerializer.SerializeToUtf8Bytes(new TransLogStub(database.PipeTransDatabaseType, dbId, zone, part));

        // Step 1: 在 AiDb TransQueue 写入半事务回查存根 (120s 后超时回查)
        var transStub = await _pipe.CreateTransaction(_appId, dbId, stubBytes).ConfigureAwait(false);

        // Step 2: 原子执行【业务本地 DB 事务 + Outbox TransRecord 落库】
        var record = new TransRecord(dbId, JsonSerializer.Serialize(envelopes), DateTimeOffset.UtcNow.ToUnixTimeSeconds());
        await database.LocalTransactionAddTransRecord(PipeTransRecordType.SendLog, record, onLocalTranAsync, zone, part).ConfigureAwait(false);

        if (SimulateCrashAfterLocalCommit)
        {
            SimulateCrashAfterLocalCommit = false;
            throw new IOException("[FaultInjection] 模拟生产者在本地DB提交后、投递MQ前进程崩溃!");
        }

        // Step 3: 发出下游消息 (如果管道支持 IBatchTransPipe 则自动合批单 RTT 提交!)
        await SendEnvelopesAsync(_pipe, envelopes).ConfigureAwait(false);
        Interlocked.Add(ref TotalSentTransCount, envelopes.Length);

        // Step 4: 清理 SendLog 与 TransQueue 存根 (即使此处宕机, 回查也能幂等兜底)
        await database.DeleteRecord(PipeTransRecordType.SendLog, dbId, zone, part).ConfigureAwait(false);
        await _pipe.DeleteTransaction(transStub).ConfigureAwait(false);
        return dbId;
    }

    internal static PipeEnvelope ToEnvelope(string fromAppId, IQueueMsg msg) =>
        new(msg.MsgId, fromAppId, msg.ToAppId, msg.GetType().Name, JsonSerializer.Serialize(msg, msg.GetType()));

    internal static async Task SendEnvelopesAsync(ITransPipe pipe, IReadOnlyList<PipeEnvelope> envelopes)
    {
        if (envelopes.Count == 0) return;
        if (pipe is IBatchTransPipe batchPipe && envelopes.Count > 1)
        {
            var items = envelopes.Select(e => (new PrepairSendMsg
            {
                ToAppId = e.ToAppId,
                MsgKey = e.MsgId,
                MsgData = JsonSerializer.SerializeToUtf8Bytes(e)
            }, TimeSpan.Zero)).ToArray();
            await batchPipe.SendMessagesBatch(items).ConfigureAwait(false);
            return;
        }
        foreach (var e in envelopes)
        {
            await pipe.SendMessage(new PrepairSendMsg
            {
                ToAppId = e.ToAppId,
                MsgKey = e.MsgId,
                MsgData = JsonSerializer.SerializeToUtf8Bytes(e)
            }, TimeSpan.Zero).ConfigureAwait(false);
        }
    }
}

/// <summary>
/// 复刻 TL.PipeQueue/Source/Core/SenderManage.cs: 超时事务回查与补偿投递
/// </summary>
public sealed class SenderManage
{
    private readonly string _appId;
    private readonly ITransPipe _pipe;
    private readonly Dictionary<PipeTransDatabaseType, IPipeTransDatabase> _dbs;
    public long CompensatedSentCount;
    public long RolledBackCleanedCount;

    public SenderManage(string appId, ITransPipe pipe, params IPipeTransDatabase[] dbs)
    {
        _appId = appId;
        _pipe = pipe;
        _dbs = dbs.ToDictionary(d => d.PipeTransDatabaseType);
    }

    public async Task<int> PollOnceAsync(CancellationToken ct = default)
    {
        var timedOut = await _pipe.ReceiveTimeoutTransactions(_appId, 32, ct).ConfigureAwait(false);
        if (timedOut.Length == 0) return 0;

        var toDelete = new List<TransPipeRecvMsg>();
        foreach (var item in timedOut)
        {
            var stub = JsonSerializer.Deserialize<TransLogStub>(item.RecvMsg.MsgData.Span)!;
            var db = _dbs[stub.DatabaseType];
            var record = await db.GetTransRecord(PipeTransRecordType.SendLog, stub.DbId, stub.Zone, stub.Part).ConfigureAwait(false);
            if (record != null)
            {
                if (!string.IsNullOrWhiteSpace(record.DbJson))
                {
                    var envelopes = JsonSerializer.Deserialize<List<PipeEnvelope>>(record.DbJson)!;
                    await PipeQueueSender.SendEnvelopesAsync(_pipe, envelopes).ConfigureAwait(false);
                    Interlocked.Add(ref CompensatedSentCount, envelopes.Count);
                }
                await db.DeleteRecord(PipeTransRecordType.SendLog, stub.DbId, stub.Zone, stub.Part).ConfigureAwait(false);
            }
            else
            {
                Interlocked.Increment(ref RolledBackCleanedCount);
            }
            toDelete.Add(item.RecvMsg);
        }
        await _pipe.DeleteTransactions(toDelete).ConfigureAwait(false);
        return timedOut.Length;
    }
}

/// <summary>
/// 复刻 TL.PipeQueue/Source/Core/ReceiverManage.cs: 消费去重 + 预处理 + 本地事务 + 级联发送 + 死信兜底
/// </summary>
public sealed class ReceiverManage
{
    private readonly string _appId;
    private readonly ITransPipe _pipe;
    private readonly Dictionary<string, TransactionInfo> _handlers = new();

    public long TotalReceivedCount;
    public long ProcessSuccessedCount;
    public long TransSuccessedCount;
    public long RepeatedCount;
    public long RetryCount;

    public ReceiverManage(string appId, ITransPipe pipe)
    {
        _appId = appId;
        _pipe = pipe;
    }

    public void RegisterTransactions(IEnumerable<TransactionInfo> infos)
    {
        foreach (var info in infos)
            _handlers[info.QueueMsgType.Name] = info;
    }

    public async Task<int> PollOnceAsync(bool includeDead = true, CancellationToken ct = default)
    {
        var msgs = await _pipe.ReceiveMessages(_appId, 32, ct).ConfigureAwait(false);
        if (msgs.Length == 0 && includeDead)
            msgs = await _pipe.ReceiveDeadMessages(_appId, 32, ct).ConfigureAwait(false);
        if (msgs.Length == 0) return 0;

        Interlocked.Add(ref TotalReceivedCount, msgs.Length);
        var toDelete = new List<TransPipeRecvMsg>();

        foreach (var item in msgs)
        {
            try
            {
                var env = JsonSerializer.Deserialize<PipeEnvelope>(item.RecvMsg.MsgData.Span)!;
                var info = _handlers[env.MsgName];
                var qMsg = (IQueueMsg)JsonSerializer.Deserialize(env.MsgJson, info.QueueMsgType)!;

                if (info.Process != null)
                {
                    await info.Process(qMsg).ConfigureAwait(false);
                    Interlocked.Increment(ref ProcessSuccessedCount);
                }
                else
                {
                    var zone = info.GetZone == null ? 0 : await info.GetZone(qMsg).ConfigureAwait(false);
                    var part = info.GetPart == null ? "" : await info.GetPart(qMsg).ConfigureAwait(false);
                    var db = info.GetDatabase!(qMsg);

                    var existing = await db.GetTransRecord(PipeTransRecordType.Receive, qMsg.MsgId, zone, part).ConfigureAwait(false);
                    if (existing != null)
                    {
                        if (!string.IsNullOrWhiteSpace(existing.DbJson))
                        {
                            var pending = JsonSerializer.Deserialize<List<PipeEnvelope>>(existing.DbJson)!;
                            await PipeQueueSender.SendEnvelopesAsync(_pipe, pending).ConfigureAwait(false);
                        }
                        await db.UpdateRecord(PipeTransRecordType.Receive, new TransRecord(qMsg.MsgId, "", DateTimeOffset.UtcNow.ToUnixTimeSeconds()), zone, part).ConfigureAwait(false);
                        Interlocked.Increment(ref RepeatedCount);
                    }
                    else
                    {
                        var pre = await info.PreProcess!(qMsg, zone).ConfigureAwait(false);
                        if (pre != null)
                        {
                            var nextEnvelopes = pre.NextMessages.Select(m => PipeQueueSender.ToEnvelope(_appId, m)).ToArray();
                            var recJson = nextEnvelopes.Length == 0 ? "" : JsonSerializer.Serialize(nextEnvelopes);
                            var rec = new TransRecord(item.RecvMsg.MsgKey, recJson, DateTimeOffset.UtcNow.ToUnixTimeSeconds());
                            await db.LocalTransactionAddTransRecord(
                                PipeTransRecordType.Receive,
                                rec,
                                () => info.TransProcess!(qMsg, pre.Dto, zone),
                                zone,
                                part).ConfigureAwait(false);

                            if (nextEnvelopes.Length > 0)
                                await PipeQueueSender.SendEnvelopesAsync(_pipe, nextEnvelopes).ConfigureAwait(false);

                            await db.UpdateRecord(PipeTransRecordType.Receive, new TransRecord(item.RecvMsg.MsgKey, "", DateTimeOffset.UtcNow.ToUnixTimeSeconds()), zone, part).ConfigureAwait(false);
                            Interlocked.Increment(ref TransSuccessedCount);
                        }
                    }
                }
                toDelete.Add(item.RecvMsg);
            }
            catch
            {
                Interlocked.Increment(ref RetryCount);
                await _pipe.ReconsumeMessage(item.RecvMsg).ConfigureAwait(false);
            }
        }

        if (toDelete.Count > 0)
            await _pipe.DeleteMessages(toDelete).ConfigureAwait(false);

        return msgs.Length;
    }
}
