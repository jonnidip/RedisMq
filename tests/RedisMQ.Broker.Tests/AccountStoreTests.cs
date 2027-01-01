using RedisMQ.Broker.Memory;
using RedisMQ.Broker.Server;
using Xunit;

namespace RedisMQ.Broker.Tests;

// Operational hardening: the runtime account directory behind BrokerServerOptions.
// Users and permissions are mutable while the broker serves; vhosts are added and
// removed through the same surface, with empty-only removal so a management call can
// never silently drop queues. The engine lifecycle tests pin the default-exchange
// predeclaration and the refusal to remove a vhost that still holds data.
public sealed class AccountStoreTests
{
    [Fact]
    public void Set_user_adds_and_replaces_an_account()
    {
        var store = new BrokerAccountStore(["/"], []);

        store.SetUser(BrokerUser.FullAccess("alice", "first", "/"));
        Assert.Equal("first", store.FindUser("alice")?.Password);

        // PUT semantics: the same name replaces the record wholesale.
        store.SetUser(BrokerUser.FullAccess("alice", "second", "/", "/other"));
        var replaced = Assert.IsType<BrokerUser>(store.FindUser("alice"));
        Assert.Equal("second", replaced.Password);
        Assert.Equal(2, replaced.Permissions?.Count);
    }

    [Fact]
    public void Startup_directory_rejects_duplicate_user_names()
    {
        var users = new[]
        {
            BrokerUser.FullAccess("alice", "first", "/"),
            BrokerUser.FullAccess("alice", "second", "/"),
        };

        var failure = Assert.Throws<BrokerConfigurationException>(
            () => new BrokerAccountStore(["/"], users));

        Assert.Contains("Duplicate broker user 'alice'", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Set_user_rejects_ambiguous_credentials()
    {
        var store = new BrokerAccountStore(["/"], []);

        Assert.Throws<BrokerConfigurationException>(
            () => { store.SetUser(new BrokerUser("both", "pw", BrokerPassword.Hash("pw"))); });
        Assert.Throws<BrokerConfigurationException>(
            () => { store.SetUser(new BrokerUser("neither")); });
        Assert.Throws<BrokerConfigurationException>(
            () => { store.SetUser(new BrokerUser("malformed", PasswordHash: "not-a-hash")); });
    }

    [Fact]
    public void Set_user_rejects_an_empty_name_and_an_invalid_permission_regex()
    {
        var store = new BrokerAccountStore(["/"], []);

        Assert.Throws<BrokerConfigurationException>(
            () => { store.SetUser(new BrokerUser("", "pw")); });
        Assert.Throws<BrokerConfigurationException>(
            () =>
            {
                store.SetUser(new BrokerUser(
                    "alice",
                    "pw",
                    Permissions: [new BrokerPermission("/", "(", ".*", ".*")]));
            });
    }

    [Fact]
    public void Remove_user_reports_whether_the_account_existed()
    {
        var store = new BrokerAccountStore(["/"], [BrokerUser.FullAccess("alice", "pw", "/")]);

        Assert.True(store.RemoveUser("alice"));
        Assert.Null(store.FindUser("alice"));
        Assert.False(store.RemoveUser("alice"));
    }

    [Fact]
    public void Snapshots_are_copies_the_caller_cannot_use_to_mutate_the_store()
    {
        var store = new BrokerAccountStore(
            ["/"],
            [BrokerUser.FullAccess("alice", "pw", "/")]);

        List<string> vhosts = [.. store.Vhosts];
        vhosts.Clear();
        Assert.Single(store.Vhosts);

        List<BrokerUser> users = [.. store.Users];
        users.Clear();
        Assert.Single(store.Users);

        // The store also copies the permission list handed to SetUser, so a caller's
        // later mutation cannot widen a live account.
        var permissions = new List<BrokerPermission>
        {
            new("/", ".*", ".*", ".*"),
        };
        store.SetUser(new BrokerUser("bob", "pw", Permissions: permissions));
        permissions.Add(new BrokerPermission("/other", ".*", ".*", ".*"));

        var bob = Assert.IsType<BrokerUser>(store.FindUser("bob"));
        Assert.Single(bob.Permissions!);
    }

    [Fact]
    public void A_refused_update_leaves_the_previous_account_in_place()
    {
        var store = new BrokerAccountStore(["/"], [BrokerUser.FullAccess("alice", "pw", "/")]);

        Assert.Throws<BrokerConfigurationException>(
            () => { store.SetUser(new BrokerUser("alice")); });

        var alice = Assert.IsType<BrokerUser>(store.FindUser("alice"));
        Assert.Equal("pw", alice.Password);
    }

    [Fact]
    public void Add_vhost_predeclares_the_default_exchanges_and_is_idempotent()
    {
        var engine = new InMemoryEngine(["/"]);
        var store = new BrokerAccountStore(["/"], [], engine);

        Assert.True(store.AddVhost("team-a"));
        Assert.False(store.AddVhost("team-a")); // already openable: no second declare

        Assert.True(store.HasVhost("team-a"));
        Assert.NotNull(engine.GetExchange("team-a", ""));
        Assert.NotNull(engine.GetExchange("team-a", "amq.direct"));
    }

    [Fact]
    public void Add_vhost_rejects_an_invalid_name()
    {
        var store = new BrokerAccountStore(["/"], []);

        Assert.Throws<BrokerConfigurationException>(() => { store.AddVhost(""); });
        Assert.Throws<BrokerConfigurationException>(() => { store.AddVhost("bad\nname"); });
        // A brace would break the Redis hash-tag key layout, so it is refused before
        // the vhost can ever reach an engine.
        Assert.Throws<BrokerConfigurationException>(() => { store.AddVhost("team{a}"); });

        // The maximum is 249 UTF-8 bytes; a byte over is refused, the boundary accepted.
        Assert.Throws<BrokerConfigurationException>(
            () => { store.AddVhost(new string('a', 250)); });
        Assert.True(store.AddVhost(new string('a', 249)));
        Assert.Equal(2, store.Vhosts.Count);
    }

    [Fact]
    public void Remove_vhost_refuses_while_the_vhost_still_holds_queues()
    {
        var engine = new InMemoryEngine(["/"]);
        var store = new BrokerAccountStore(["/"], [], engine);
        store.AddVhost("team-a");
        engine.DeclareQueue(new QueueInfo("team-a", "orders"));

        Assert.Throws<InvalidOperationException>(() => { store.RemoveVhost("team-a"); });

        // The refusal is atomic: the vhost stays openable and its queue survives.
        Assert.True(store.HasVhost("team-a"));
        Assert.NotNull(engine.GetQueue("team-a", "orders"));
    }

    [Fact]
    public void Remove_vhost_drops_an_empty_vhost_and_reports_absence()
    {
        var engine = new InMemoryEngine(["/"]);
        var store = new BrokerAccountStore(["/"], [], engine);
        store.AddVhost("team-a");

        Assert.True(store.RemoveVhost("team-a"));
        Assert.False(store.HasVhost("team-a"));
        Assert.Null(engine.GetExchange("team-a", ""));
        Assert.False(store.RemoveVhost("team-a"));
    }

    [Fact]
    public void Remove_vhost_refuses_while_a_custom_exchange_or_binding_remains()
    {
        var engine = new InMemoryEngine(["/"]);
        var store = new BrokerAccountStore(["/"], [], engine);
        store.AddVhost("team-a");

        engine.DeclareExchange(new ExchangeInfo("team-a", "events", "topic"));
        Assert.Throws<InvalidOperationException>(() => { store.RemoveVhost("team-a"); });
        Assert.True(store.HasVhost("team-a"));
    }
}