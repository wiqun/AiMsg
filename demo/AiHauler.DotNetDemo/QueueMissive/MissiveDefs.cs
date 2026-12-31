using System.Text.Json;
using TL.PipeQueue;

namespace TL.QueueMissive;

public record PreResult<TDto>(TDto Dto, IList<IQueueMsg> NextMissives, bool NeedDoProProcess) where TDto : class, new();

public struct PreR<TDto> where TDto : class, new()
{
    public required TDto Dto { get; set; }
    public required IList<IQueueMsg> NextMissives { get; set; }
    public required bool NeedDoProProcess { get; set; }
}

/// <summary>
/// 后处理自动封装公函 (对应 TL.QueueMissive/Source/Msg/QueueMsg_ProMissive.cs)
/// </summary>
public sealed class QueueMsg_ProMissive : BaseQueueMsg
{
    public string TargetAppId { get; set; } = "";
    public override string ToAppId => TargetAppId;
    public string TransMissiveName { get; set; } = "";
    public string RDtoJson { get; set; } = "";
}

/// <summary>
/// 事务公函定义 (与 TL.QueueMissive/Source/TransMissiveDef.cs 业务调用方式 100% 兼容)
/// 架构顺带优化: 使用强类型闭包含蓄派发替代原版 TransMissiveDefObject 的 MethodInfo.Invoke 反射调用!
/// </summary>
public sealed class TransMissiveDef
{
    internal TransactionInfo Info { get; }
    internal Func<QueueMsg_ProMissive, Task>? ProInvoker { get; }
    internal string MissiveName { get; }
    public bool HasProProcess => ProInvoker != null;

    private TransMissiveDef(string missiveName, TransactionInfo info, Func<QueueMsg_ProMissive, Task>? proInvoker)
    {
        MissiveName = missiveName;
        Info = info;
        ProInvoker = proInvoker;
    }

    public static TransMissiveDef Create<T, TDto>(
        IPipeTransDatabase database,
        Func<T, Task<int>> getZone,
        Func<T, Task<string>> getPart,
        Func<T, Task<PreResult<TDto>?>> preProcess,
        Func<TDto, Task> transProcess)
        where T : class, IQueueMsg, new()
        where TDto : class, new()
    {
        var info = new TransactionInfo(
            typeof(T),
            _ => database,
            m => getZone((T)m),
            m => getPart((T)m),
            async (m, _) =>
            {
                var pre = await preProcess((T)m).ConfigureAwait(false);
                return pre == null ? null : new PreProcessResult(pre.Dto, pre.NextMissives);
            },
            (_, dto, _) => transProcess((TDto)dto),
            null);
        return new TransMissiveDef(typeof(T).Name, info, null);
    }

    public static TransMissiveDef CreateWithPro<T, TDto, TRDto>(
        IPipeTransDatabase database,
        Func<T, Task<int>> getZone,
        Func<T, Task<string>> getPart,
        Func<T, Task<PreResult<TDto>?>> preProcess,
        Func<TDto, Task> transProcess,
        Func<TRDto, Task> proProcess)
        where T : class, IQueueMsg, new()
        where TRDto : class, new()
        where TDto : class, TRDto, new()
    {
        var info = new TransactionInfo(
            typeof(T),
            _ => database,
            m => getZone((T)m),
            m => getPart((T)m),
            async (m, _) =>
            {
                var typed = (T)m;
                var pre = await preProcess(typed).ConfigureAwait(false);
                if (pre == null) return null;
                IList<IQueueMsg> nexts = pre.NextMissives;
                if (pre.NeedDoProProcess)
                {
                    var proMsg = new QueueMsg_ProMissive
                    {
                        TargetAppId = typed.ToAppId,
                        TransMissiveName = typeof(T).Name,
                        RDtoJson = JsonSerializer.Serialize<TRDto>(pre.Dto)
                    };
                    nexts = [.. nexts, proMsg];
                }
                return new PreProcessResult(pre.Dto, nexts);
            },
            (_, dto, _) => transProcess((TDto)dto),
            null);

        Func<QueueMsg_ProMissive, Task> proInvoker = pm =>
        {
            var rdto = JsonSerializer.Deserialize<TRDto>(pm.RDtoJson)!;
            return proProcess(rdto);
        };
        return new TransMissiveDef(typeof(T).Name, info, proInvoker);
    }
}

public sealed class NoTransMissiveDef
{
    internal TransactionInfo Info { get; }
    private NoTransMissiveDef(TransactionInfo info) => Info = info;

    public static NoTransMissiveDef Create<T>(Func<T, Task> process) where T : class, IQueueMsg, new() =>
        new(new TransactionInfo(typeof(T), null, null, null, null, null, m => process((T)m)));
}

public static class ReceiveHelper
{
    public static TransactionInfo[] ToTransactionInfos(this IEnumerable<TransMissiveDef> defs)
    {
        var list = defs.ToList();
        var infos = list.Select(d => d.Info).ToList();
        var proMap = list.Where(d => d.HasProProcess).ToDictionary(d => d.MissiveName, d => d.ProInvoker!);
        if (proMap.Count > 0)
        {
            infos.Add(new TransactionInfo(
                typeof(QueueMsg_ProMissive),
                null, null, null, null, null,
                m =>
                {
                    var pm = (QueueMsg_ProMissive)m;
                    return proMap[pm.TransMissiveName](pm);
                }));
        }
        return [.. infos];
    }

    public static TransactionInfo[] ToTransactionInfos(this IEnumerable<NoTransMissiveDef> defs) =>
        defs.Select(d => d.Info).ToArray();
}
