using System.Linq;
using RedisMQ.Redis;
using Xunit;

namespace RedisMQ.Broker.Tests;

// M4 Task 13: consumer group / PEL reclaim consuming RedisCapabilities.ReclaimCommand.
public sealed class ReclaimTests
{
    [Fact]
    public void XClaim_command_round_trips_stream_ids()
    {
        WriteCommand command = WriteCommand.XClaim("/v", "q", "123-1", "456-2");

        Assert.Equal(WriteCommandKind.XClaim, command.Kind);
        Assert.Equal("/v", command.Vhost);
        Assert.Equal("q", command.Queue);
        Assert.Equal(["123-1", "456-2"], command.StreamIds!);

        var fields = command.ToStreamFields();
        Assert.Contains(("stream-ids", "123-1,456-2"), fields);
        Assert.Contains(("queue", "q"), fields);

        WriteCommand decoded = WriteCommand.FromStreamFields(WriteCommandKind.XClaim, fields);
        Assert.Equal(WriteCommandKind.XClaim, decoded.Kind);
        Assert.Equal("/v", decoded.Vhost);
        Assert.Equal("q", decoded.Queue);
        Assert.Equal(["123-1", "456-2"], decoded.StreamIds!);
    }

    [Fact]
    public void XClaim_with_empty_stream_ids_round_trips()
    {
        WriteCommand command = WriteCommand.XClaim("/v", "q");

        var fields = command.ToStreamFields();
        Assert.Contains(("stream-ids", string.Empty), fields);

        WriteCommand decoded = WriteCommand.FromStreamFields(WriteCommandKind.XClaim, fields);
        Assert.Empty(decoded.StreamIds!);
    }
}
