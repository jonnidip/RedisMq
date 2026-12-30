using RedisMQ.Broker.Codec;
using Xunit;

namespace RedisMQ.Broker.Tests;

public sealed class FieldValueEqualityTests
{
    [Fact]
    public void Equal_values_have_equal_hash_codes_for_each_supported_payload()
    {
        var firstTable = CreateTable(
            ("alpha", FieldValue.From(1)),
            ("beta", FieldValue.From("value")));
        var secondTable = CreateTable(
            ("beta", FieldValue.From("value")),
            ("alpha", FieldValue.From(1)));
        DateTimeOffset utc = new(2025, 1, 2, 3, 4, 5, TimeSpan.Zero);
        var sameInstantWithOffset = utc.ToOffset(TimeSpan.FromHours(2));

        (FieldValue Left, FieldValue Right)[] equalValues =
        [
            (FieldValue.Null, FieldValue.Null),
            (FieldValue.From(true), FieldValue.From(true)),
            (FieldValue.From((sbyte)-4), FieldValue.From((sbyte)-4)),
            (FieldValue.From((byte)4), FieldValue.From((byte)4)),
            (FieldValue.From((short)-300), FieldValue.From((short)-300)),
            (FieldValue.From((ushort)300), FieldValue.From((ushort)300)),
            (FieldValue.From(-70000), FieldValue.From(-70000)),
            (FieldValue.From(5_000_000_000L), FieldValue.From(5_000_000_000L)),
            (DecodeUnsignedLong(), DecodeUnsignedLong()),
            (FieldValue.From(1.25f), FieldValue.From(1.25f)),
            (FieldValue.From(2.5d), FieldValue.From(2.5d)),
            (FieldValue.From(3.125m), FieldValue.From(3.125m)),
            (FieldValue.From("value"), FieldValue.From("value")),
            (FieldValue.From([1, 2, 3]), FieldValue.From([1, 2, 3])),
            (FieldValue.From(utc), FieldValue.From(sameInstantWithOffset)),
            (FieldValue.From(firstTable), FieldValue.From(secondTable)),
            (FieldValue.List(FieldValue.From(1), FieldValue.From("two")),
                FieldValue.List(FieldValue.From(1), FieldValue.From("two"))),
        ];

        foreach (var (left, right) in equalValues)
        {
            Assert.Equal(left, right);
            Assert.Equal(left.GetHashCode(), right.GetHashCode());
            Assert.Contains(right, new HashSet<FieldValue> { left });
        }
    }

    [Fact]
    public void Values_with_different_letters_or_payloads_are_not_equal()
    {
        Assert.NotEqual(FieldValue.From((sbyte)1), FieldValue.From((byte)1));
        Assert.NotEqual(FieldValue.From("value"), FieldValue.From("Value"));
        Assert.NotEqual(FieldValue.From([1, 2]), FieldValue.From([1, 3]));
        Assert.NotEqual(
            FieldValue.From(CreateTable(("key", FieldValue.From(1)))),
            FieldValue.From(CreateTable(("key", FieldValue.From(2)))));
        Assert.NotEqual(
            FieldValue.From(CreateTable(("first", FieldValue.From(1)))),
            FieldValue.From(CreateTable(("other", FieldValue.From(1)))));
        Assert.NotEqual(
            FieldValue.From(CreateTable(("key", FieldValue.From(1)))),
            FieldValue.From(CreateTable(
                ("key", FieldValue.From(1)),
                ("extra", FieldValue.From(2)))));
        Assert.NotEqual(
            FieldValue.List(FieldValue.From(1), FieldValue.From(2)),
            FieldValue.List(FieldValue.From(2), FieldValue.From(1)));
        Assert.NotEqual(
            FieldValue.List(FieldValue.From(1)),
            FieldValue.List(FieldValue.From(1), FieldValue.From(2)));
        Assert.NotEqual(FieldValue.Null, default);
        Assert.False(FieldValue.Null.Equals(null));
        Assert.False(FieldValue.Null.Equals("not a field value"));
    }

    [Fact]
    public void Same_letter_with_different_raw_types_or_unknown_payload_is_not_equal()
    {
        // Same wire letter but the CLR payload types differ: never equal.
        var intValue = new FieldValue('I', 1);
        var longValue = new FieldValue('I', 1L);
        Assert.NotEqual(intValue, longValue);
        Assert.False(intValue.Equals(longValue));

        // Same letter and same unknown CLR payload type: falls through the switch.
        var unknownLeft = new FieldValue('I', new object());
        var unknownRight = new FieldValue('I', new object());
        Assert.NotEqual(unknownLeft, unknownRight);
        Assert.False(unknownLeft.Equals(unknownRight));
    }

    [Fact]
    public void To_string_formats_null_bytes_arrays_and_scalar_values()
    {
        Assert.Equal("('V', null)", FieldValue.Null.ToString());
        Assert.Equal("('x', byte[2])", FieldValue.From([1, 2]).ToString());
        Assert.Equal("('A', FieldValue[1])", FieldValue.List(FieldValue.From(1)).ToString());
        Assert.Equal("('I', 42)", FieldValue.From(42).ToString());
    }

    private static FieldTable CreateTable(params (string Key, FieldValue Value)[] entries)
    {
        var table = new FieldTable();
        foreach (var (key, value) in entries)
        {
            table.Add(key, value);
        }
        return table;
    }

    private static FieldValue DecodeUnsignedLong()
    {
        byte[] wire = [0, 0, 0, 11, 1, (byte)'k', (byte)'L', 0, 0, 0, 0, 0, 0, 0, 42];
        var reader = new ByteReader(wire);
        Assert.True(reader.TryReadFieldTable(out var table));
        return table["k"];
    }
}