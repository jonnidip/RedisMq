using System.Net;
using System.Reflection;
using StackExchange.Redis;

namespace RedisMQ.Redis.Tests;

/// <summary>Test seam exposing scripted command handling on a fake IDatabase.</summary>
public interface IScriptedDatabase : IDatabase
{
    bool Connected { get; set; }

    string? Host { get; set; }

    Func<string, object[], RedisResult?>? Handler { get; set; }

    Action<string>? KeyDeleteHandler { get; set; }
}

/// <summary>Test seam exposing connection state on a fake IConnectionMultiplexer.</summary>
public interface IScriptedMultiplexer : IConnectionMultiplexer
{
    bool Connected { get; set; }

    string? Host { get; set; }
}

internal static class ScriptedRedis
{
    public static IScriptedDatabase Create(
        Func<string, object[], RedisResult?> handler,
        bool connected = true,
        string? host = "127.0.0.1")
    {
        IScriptedDatabase database = DispatchProxy.Create<IScriptedDatabase, ScriptedDatabaseProxy>();
        database.Handler = handler;
        database.Connected = connected;
        database.Host = host;
        return database;
    }
}

public class ScriptedDatabaseProxy : DispatchProxy
{
    private bool _connected = true;
    private string? _host = "127.0.0.1";
    private Func<string, object[], RedisResult?>? _handler;
    private Action<string>? _keyDeleteHandler;
    private IConnectionMultiplexer? _multiplexer;
    private long _nextStreamId;

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (targetMethod is null)
        {
            return null;
        }

        switch (targetMethod.Name)
        {
            case "get_Connected":
                return _connected;
            case "set_Connected":
                _connected = (bool)args![0]!;
                return null;
            case "get_Host":
                return _host;
            case "set_Host":
                _host = args![0] as string;
                return null;
            case "get_Handler":
                return _handler;
            case "set_Handler":
                _handler = (Func<string, object[], RedisResult?>?)args![0];
                return null;
            case "get_KeyDeleteHandler":
                return _keyDeleteHandler;
            case "set_KeyDeleteHandler":
                _keyDeleteHandler = (Action<string>?)args![0];
                return null;
            case "get_Multiplexer":
                return _multiplexer ??= ScriptedMultiplexerProxy.Create(_connected, _host);
            case "Execute":
            {
                string command = args![0]?.ToString() ?? string.Empty;
                object[] parameters = ExtractParameters(args);
                return _handler?.Invoke(command, parameters);
            }
            case "ExecuteAsync":
            {
                string command = args![0]?.ToString() ?? string.Empty;
                object[] parameters = ExtractParameters(args);
                RedisResult? result = _handler?.Invoke(command, parameters);
                return result is null
                    ? Task.FromResult<RedisResult>(null!)
                    : Task.FromResult(result);
            }
            case "StreamAddAsync":
            {
                long id = Interlocked.Increment(ref _nextStreamId);
                return Task.FromResult<RedisValue>(new RedisValue($"{id}-0"));
            }
            case "StreamDeleteAsync":
                return Task.FromResult<long>(0);
            case "KeyDeleteAsync":
                _keyDeleteHandler?.Invoke(args![0]?.ToString() ?? string.Empty);
                return Task.FromResult(true);
            case "KeyRenameAsync":
                return Task.FromResult(true);
            case "KeyExistsAsync":
                return Task.FromResult(false);
        }

        Type returnType = targetMethod.ReturnType;
        if (returnType == typeof(void))
        {
            return null;
        }

        return returnType.IsValueType ? Activator.CreateInstance(returnType) : null;
    }

    private static object[] ExtractParameters(object?[] args)
    {
        if (args.Length < 2)
        {
            return [];
        }

        if (args[1] is object[] array)
        {
            return array;
        }

        if (args[1] is ICollection<object> collection)
        {
            object[] result = new object[collection.Count];
            collection.CopyTo(result, 0);
            return result;
        }

        return [];
    }
}

public class ScriptedMultiplexerProxy : DispatchProxy
{
    private bool _connected = true;
    private string? _host = "127.0.0.1";

    public static IConnectionMultiplexer Create(bool connected, string? host)
    {
        IScriptedMultiplexer multiplexer =
            DispatchProxy.Create<IScriptedMultiplexer, ScriptedMultiplexerProxy>();
        multiplexer.Connected = connected;
        multiplexer.Host = host;
        return multiplexer;
    }

    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        if (targetMethod is null)
        {
            return null;
        }

        switch (targetMethod.Name)
        {
            case "get_Connected":
                return _connected;
            case "set_Connected":
                _connected = (bool)args![0]!;
                return null;
            case "get_Host":
                return _host;
            case "set_Host":
                _host = args![0] as string;
                return null;
            case "get_IsConnected":
                return _connected;
            case "GetEndPoints":
                return Endpoints();
        }

        Type returnType = targetMethod.ReturnType;
        if (returnType == typeof(void))
        {
            return null;
        }

        return returnType.IsValueType ? Activator.CreateInstance(returnType) : null;
    }

    private EndPoint[] Endpoints()
    {
        if (_host is null)
        {
            return [];
        }

        return IPAddress.TryParse(_host, out IPAddress? address)
            ? [new IPEndPoint(address, 6379)]
            : [new DnsEndPoint(_host, 6379)];
    }
}
