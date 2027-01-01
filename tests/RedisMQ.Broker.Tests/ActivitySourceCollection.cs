using Xunit;

namespace RedisMQ.Broker.Tests;

/// <summary>Groups tests that touch the shared, process-global <see cref="ActivitySource"/>
/// so they never run in parallel with each other.</summary>
[CollectionDefinition("ActivitySource", DisableParallelization = true)]
public sealed class ActivitySourceTestCollection
{
}
