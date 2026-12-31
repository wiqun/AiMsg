using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using TL.AiHauler.Client;
using TL.Hauler;
using TL.PipeQueue;
using TL.QueueMissive;

// ============================================================================
// AiHauler .NET 10 端到端业务适配与性能验证 Demo
// 100% 适配 TL.Hauler.ITransPipe / TL.PipeQueue / TL.QueueMissive 业务模式
// ============================================================================

var serverUrl = args.Length > 0 ? args[0] : "http://127.0.0.1:18765";
using var pipe = new AiDbTransPipe(serverUrl);

const string AppId = "OrderService";
await pipe.ResetServerClockAsync();
await pipe.Clear(AppId);

var bizDb = new InMemoryTransDatabase();
var sender = new PipeQueueSender(AppId, pipe);
var senderManage = new SenderManage(AppId, pipe, bizDb);
var receiverManage = new ReceiverManage(AppId, pipe);
var biz = new OrderTrainBusiness();

// 100% 复用 TL.QueueMissive 现有声明式业务注册范式!
var transDefs = new[]
{
    TransMissiveDef.CreateWithPro<Missive_Train1, DtoTrain1, RDtoTrain1>(
        bizDb, biz.GetZone1, biz.GetPart1, biz.PreProcess1, biz.TransProcess1, biz.ProProcess1),
    TransMissiveDef.Create<Missive_Train2, DtoTrain2>(
        bizDb, biz.GetZone2, biz.GetPart2, biz.PreProcess2, biz.TransProcess2)
};
var noTransDefs = new[]
{
    NoTransMissiveDef.Create<Missive_Train3>(biz.Process3),
    NoTransMissiveDef.Create<Missive_NoTransPay>(biz.ProcessNoTrans)
};
receiverManage.RegisterTransactions(transDefs.ToTransactionInfos().Concat(noTransDefs.ToTransactionInfos()));

Console.WriteLine("======================================================================");
Console.WriteLine("  AiHauler (wiqun/AiDb) x TL.PipeQueue x TL.QueueMissive E2E Demo");
Console.WriteLine("======================================================================");

// ---------- 场景 1: 非事务消息 (NoTransMissiveDef) ----------
await sender.SendNoTransMsgs([new Missive_NoTransPay { OrderId = 1001 }]);
await DrainReceiverAsync(receiverManage);
Assert(biz.NoTransCount == 1, "Scenario 1 failed: NoTransCount != 1");
Console.WriteLine("[PASS] 1. NoTransMissiveDef 直发与消费成功 (Zero-reflection delegate)");

// ---------- 场景 2: 三级级联事务 + 后处理 (对应 TrainQueueManageTests) ----------
int localTxCount = 0;
await sender.LocalTransactionSendTranMsgs(
    bizDb,
    [new Missive_Train1 { OrderId = 2001 }],
    () => { localTxCount++; return Task.CompletedTask; },
    zone: 100, part: "p1");
await DrainReceiverAsync(receiverManage);
Assert(localTxCount == 1 && biz.Trans1 == 1 && biz.Pro1 == 1 && biz.Trans2 == 1 && biz.NoTrans3 == 1,
    $"Scenario 2 failed: T1={biz.Trans1}, P1={biz.Pro1}, T2={biz.Trans2}, N3={biz.NoTrans3}");
Console.WriteLine("[PASS] 2. Train 三级级联 (Trans1+ProProcess -> Trans2 -> NoTrans3) 端到端通过");

// ---------- 场景 3: 生产者崩溃 + 超时事务回查补偿 (Zero-Loss 验证) ----------
sender.SimulateCrashAfterLocalCommit = true;
bool crashedAsExpected = false;
try
{
    await sender.LocalTransactionSendTranMsgs(
        bizDb,
        [new Missive_Train1 { OrderId = 3001 }],
        () => { localTxCount++; return Task.CompletedTask; },
        zone: 100, part: "p1");
}
catch (IOException)
{
    crashedAsExpected = true;
}
Assert(crashedAsExpected && biz.Trans1 == 1, "Scenario 3: crash injection failed");
// 推进服务端时钟使 TransQueue 半事务存根超时, 触发 SenderManage 补偿投递
await pipe.AdvanceServerClockAsync(TimeSpan.FromSeconds(5));
int recoveredTx = await senderManage.PollOnceAsync();
Assert(recoveredTx == 1 && senderManage.CompensatedSentCount == 1, "Scenario 3: SenderManage checkback failed");
await DrainReceiverAsync(receiverManage);
Assert(biz.Trans1 == 2 && biz.Pro1 == 2 && biz.Trans2 == 2 && biz.NoTrans3 == 2,
    "Scenario 3: recovered chain did not finish");
Console.WriteLine("[PASS] 3. 生产者宕机 + AiDb TransQueue 超时回查补偿投递 (零消息丢失)");

// ---------- 场景 4: 消费者租约代际 Fencing + 死信隔离 (Bug #1 回归验证) ----------
const string FaultApp = "FaultTestApp";
await pipe.Clear(FaultApp);
await pipe.ResetServerClockAsync();

// 投递一条毒丸消息, 连续 2 次消费不删除(或 NACK)使其达到死信阈值 (fast-timeouts: maxRedelivery=2 -> dc=3 进死信)
await pipe.SendMessage(new PrepairSendMsg { ToAppId = FaultApp, MsgKey = "poison_001", MsgData = "poison"u8.ToArray() }, TimeSpan.Zero);
var r1 = await pipe.ReceiveMessages(FaultApp, 10);
Assert(r1.Length == 1, "Fault r1");
await pipe.AdvanceServerClockAsync(TimeSpan.FromSeconds(3)); // 租约过期

var r2 = await pipe.ReceiveMessages(FaultApp, 10);
Assert(r2.Length == 1, "Fault r2");
// 验证乐观 Fencing: 旧消费者(dc=1)试图删除已被新消费者(dc=2)持有的消息, 必须抛出异常被拒!
bool fenced = false;
try { await pipe.DeleteMessage(r1[0].RecvMsg); } catch (InvalidOperationException) { fenced = true; }
Assert(fenced, "Scenario 4: stale consumer was NOT fenced!");

// 再推进时钟过期, 同时投递同分片健康消息 healthy_001, 验证批量 Receive 时 poison_001 转死信不会污染 healthy_001 (修复 TL.Hauler Bug #1)
await pipe.AdvanceServerClockAsync(TimeSpan.FromSeconds(3));
await pipe.SendMessage(new PrepairSendMsg { ToAppId = FaultApp, MsgKey = "healthy_001", MsgData = "ok"u8.ToArray() }, TimeSpan.Zero);
var batch = await pipe.ReceiveMessages(FaultApp, 10);
Assert(batch.Length == 2, "Scenario 4: expected both poison and healthy in batch");

var gPoison = await pipe.GrabMessageAsync(FaultApp, "poison_001");
var gHealthy = await pipe.GrabMessageAsync(FaultApp, "healthy_001");
Assert(gPoison is { Status: MsgStatus.Dead, DeliveryCount: 3 }, $"poison status wrong: {gPoison}");
Assert(gHealthy is { Status: MsgStatus.Normal, DeliveryCount: 1 }, $"healthy corrupted (Bug #1!): {gHealthy}");
Console.WriteLine("[PASS] 4. 租约代际 CAS Fencing 拦截僵尸消费者 + 死信隔离 (修复 TL.Hauler Lua Bug #1/#2/#3)");

// ---------- 场景 5: 端到端 .NET 10 -> Rust AiDb 网络压测 (对齐 MsgBenchmarkTests 10,000 条) ----------
const string BenchApp = "BenchUser";
await pipe.Clear(BenchApp);
await pipe.ResetServerClockAsync();

var payloadBytes = Encoding.UTF8.GetBytes(new string('A', 200));
const int TotalMsgs = 10_000;

// 5a. 单条并发 SendMessage (模拟原版 SendPileUp, 32 并发)
var swSingle = Stopwatch.StartNew();
await Parallel.ForEachAsync(Enumerable.Range(0, TotalMsgs), new ParallelOptions { MaxDegreeOfParallelism = 32 }, async (i, _) =>
{
    await pipe.SendMessage(new PrepairSendMsg { ToAppId = BenchApp, MsgKey = $"e2e_s_{i:D6}", MsgData = payloadBytes }, TimeSpan.Zero);
});
swSingle.Stop();
double singleOps = TotalMsgs / swSingle.Elapsed.TotalSeconds;

// 5b. 消费 + 批量删除全部 10,000 条
var swDrain = Stopwatch.StartNew();
int drained = 0;
while (drained < TotalMsgs)
{
    var recvd = await pipe.ReceiveMessages(BenchApp, 64);
    if (recvd.Length == 0) break;
    await pipe.DeleteMessages(recvd.Select(x => x.RecvMsg));
    drained += recvd.Length;
}
swDrain.Stop();
Assert(drained == TotalMsgs, $"Expected {TotalMsgs} drained, got {drained}");

// 5c. 原生 IBatchTransPipe 批量入队 10,000 条 (batch=50, 16 并发)
await pipe.Clear(BenchApp);
var swBatch = Stopwatch.StartNew();
var chunks = Enumerable.Range(0, TotalMsgs).Chunk(50).ToArray();
await Parallel.ForEachAsync(chunks, new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (chunk, _) =>
{
    var batchItems = chunk.Select(i => (new PrepairSendMsg { ToAppId = BenchApp, MsgKey = $"e2e_b_{i:D6}", MsgData = payloadBytes }, TimeSpan.Zero)).ToArray();
    await pipe.SendMessagesBatch(batchItems);
});
swBatch.Stop();
double batchOps = TotalMsgs / swBatch.Elapsed.TotalSeconds;

var stats = await pipe.GetStatsAsync();
var summary = new
{
    e2eSingleSend10k = new { count = TotalMsgs, elapsedMs = Math.Round(swSingle.Elapsed.TotalMilliseconds, 1), opsPerSec = Math.Round(singleOps, 0) },
    e2eRecvDelete10k = new { count = TotalMsgs, elapsedMs = Math.Round(swDrain.Elapsed.TotalMilliseconds, 1), opsPerSec = Math.Round(TotalMsgs / swDrain.Elapsed.TotalSeconds, 0) },
    e2eBatchSend10k = new { count = TotalMsgs, batchSize = 50, elapsedMs = Math.Round(swBatch.Elapsed.TotalMilliseconds, 1), opsPerSec = Math.Round(batchOps, 0) },
    serverStats = stats
};

Console.WriteLine("----------------------------------------------------------------------");
Console.WriteLine("[PASS] 5. .NET 10 -> Rust AiDb (sync WAL Group Commit) 真实跨进程压测:");
Console.WriteLine(JsonSerializer.Serialize(summary, new JsonSerializerOptions { WriteIndented = true }));

static async Task DrainReceiverAsync(ReceiverManage mgr)
{
    for (int round = 0; round < 10; round++)
    {
        var n = await mgr.PollOnceAsync();
        if (n == 0) break;
    }
}

static void Assert(bool cond, string msg)
{
    if (!cond) throw new Exception($"ASSERTION FAILED: {msg}");
}

// ---------- 业务 DTO 与测试数据库 ----------
sealed class InMemoryTransDatabase : IPipeTransDatabase
{
    private readonly ConcurrentDictionary<string, TransRecord> _records = new();
    public PipeTransDatabaseType PipeTransDatabaseType => PipeTransDatabaseType.MySql;

    public Task<TransRecord?> GetTransRecord(PipeTransRecordType type, string dbId, int zone, string part) =>
        Task.FromResult(_records.TryGetValue($"{type}:{dbId}", out var r) ? r : null);

    public async Task LocalTransactionAddTransRecord(PipeTransRecordType type, TransRecord? record, Func<Task> onLocalTranAsync, int zone, string part)
    {
        await onLocalTranAsync().ConfigureAwait(false);
        if (record != null) _records[$"{type}:{record.DbId}"] = record;
    }

    public Task UpdateRecord(PipeTransRecordType type, TransRecord record, int zone, string part)
    {
        _records[$"{type}:{record.DbId}"] = record;
        return Task.CompletedTask;
    }

    public Task DeleteRecord(PipeTransRecordType type, string dbId, int zone, string part)
    {
        _records.TryRemove($"{type}:{dbId}", out _);
        return Task.CompletedTask;
    }
}

sealed class Missive_NoTransPay : BaseQueueMsg { public override string ToAppId => "OrderService"; public long OrderId { get; set; } }
sealed class Missive_Train1 : BaseQueueMsg { public override string ToAppId => "OrderService"; public long OrderId { get; set; } }
sealed class Missive_Train2 : BaseQueueMsg { public override string ToAppId => "OrderService"; public long OrderId { get; set; } }
sealed class Missive_Train3 : BaseQueueMsg { public override string ToAppId => "OrderService"; public long OrderId { get; set; } }

class RDtoTrain1 { public decimal Amount { get; set; } }
sealed class DtoTrain1 : RDtoTrain1 { public string Buyer { get; set; } = ""; }
sealed class DtoTrain2 { public long OrderId { get; set; } }

sealed class OrderTrainBusiness
{
    public int NoTransCount, Trans1, Pro1, Trans2, NoTrans3;
    public Task ProcessNoTrans(Missive_NoTransPay m) { Interlocked.Increment(ref NoTransCount); return Task.CompletedTask; }
    public Task<int> GetZone1(Missive_Train1 m) => Task.FromResult(100);
    public Task<string> GetPart1(Missive_Train1 m) => Task.FromResult("p1");
    public Task<PreResult<DtoTrain1>?> PreProcess1(Missive_Train1 m) =>
        Task.FromResult<PreResult<DtoTrain1>?>(new PreResult<DtoTrain1>(
            new DtoTrain1 { Amount = 99.5m, Buyer = $"u_{m.OrderId}" },
            [new Missive_Train2 { OrderId = m.OrderId }],
            NeedDoProProcess: true));
    public Task TransProcess1(DtoTrain1 dto) { Interlocked.Increment(ref Trans1); return Task.CompletedTask; }
    public Task ProProcess1(RDtoTrain1 dto) { Interlocked.Increment(ref Pro1); return Task.CompletedTask; }

    public Task<int> GetZone2(Missive_Train2 m) => Task.FromResult(200);
    public Task<string> GetPart2(Missive_Train2 m) => Task.FromResult("p2");
    public Task<PreResult<DtoTrain2>?> PreProcess2(Missive_Train2 m) =>
        Task.FromResult<PreResult<DtoTrain2>?>(new PreResult<DtoTrain2>(
            new DtoTrain2 { OrderId = m.OrderId },
            [new Missive_Train3 { OrderId = m.OrderId }],
            NeedDoProProcess: false));
    public Task TransProcess2(DtoTrain2 dto) { Interlocked.Increment(ref Trans2); return Task.CompletedTask; }
    public Task Process3(Missive_Train3 m) { Interlocked.Increment(ref NoTrans3); return Task.CompletedTask; }
}
