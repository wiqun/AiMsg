using System.Diagnostics;

namespace TL.Hauler;

/// <summary>
/// 消息状态 (与 TL.Hauler/Source/MsgStatus.cs 100% 一致)
/// </summary>
public enum MsgStatus
{
    Normal = 1,
    Dead = 2
}

/// <summary>
/// 准备发送的消息 (与 TL.Hauler/Source/PrepairSendMsg.cs 100% 一致)
/// </summary>
public readonly struct PrepairSendMsg
{
    public required string ToAppId { get; init; }
    public required string MsgKey { get; init; }
    public required ReadOnlyMemory<byte> MsgData { get; init; }
}

/// <summary>
/// 接收消息基类 (与 TL.Hauler/Source/TransPipeRecvMsg.cs 100% 一致)
/// </summary>
public abstract record TransPipeRecvMsg
{
    public abstract string MsgKey { get; }
    public abstract ReadOnlyMemory<byte> MsgData { get; }
}

/// <summary>
/// 带链路追踪上下文的接收消息 (与 TL.Hauler/Source/RecvMsgWithTrace.cs 100% 一致)
/// </summary>
public readonly struct RecvMsgWithTrace
{
    public required TransPipeRecvMsg RecvMsg { get; init; }
    public ActivityContext? ParentContext { get; init; }
}

/// <summary>
/// 事务消息管道主接口 (与 TL.Hauler/Source/ITransPipe.cs 签名 100% 一致)
/// 上层 TL.PipeQueue 与 TL.QueueMissive 零业务代码改动即可切换到底层 AiDb!
/// </summary>
public interface ITransPipe
{
    Task<RecvMsgWithTrace[]> ReceiveMessages(string appId, int maxCount, CancellationToken cancellationToken = default);
    Task<RecvMsgWithTrace[]> ReceiveDeadMessages(string appId, int maxCount, CancellationToken cancellationToken = default);
    Task<bool> SendMessage(PrepairSendMsg msg, TimeSpan delay);
    Task DeleteMessages(IEnumerable<TransPipeRecvMsg> msgs);
    Task ReconsumeMessage(TransPipeRecvMsg msg);
    Task<TransPipeRecvMsg> CreateTransaction(string appId, string id, ReadOnlyMemory<byte> dbData);
    Task DeleteTransactions(IEnumerable<TransPipeRecvMsg> transes);
    Task<RecvMsgWithTrace[]> ReceiveTimeoutTransactions(string appId, int maxCount, CancellationToken cancellationToken = default);
    Task Clear(string appId);
}

/// <summary>
/// 可选的非破坏性扩展接口: 释放 AiDb WriteBatch 批量原子入队 + 服务端长轮询唤醒红利
/// </summary>
public interface IBatchTransPipe : ITransPipe
{
    Task<bool[]> SendMessagesBatch(IReadOnlyList<(PrepairSendMsg Msg, TimeSpan Delay)> msgs);
    Task<RecvMsgWithTrace[]> ReceiveMessagesLongPoll(string appId, int maxCount, TimeSpan waitTimeout, CancellationToken cancellationToken = default);
    Task<RecvMsgWithTrace[]> ReceiveTimeoutTransactionsLongPoll(string appId, int maxCount, TimeSpan waitTimeout, CancellationToken cancellationToken = default);
}

public static class HaulerExt
{
    public static Task DeleteMessage(this ITransPipe transPipe, TransPipeRecvMsg msg) =>
        transPipe.DeleteMessages([msg]);

    public static Task DeleteTransaction(this ITransPipe transPipe, TransPipeRecvMsg trans) =>
        transPipe.DeleteTransactions([trans]);
}
