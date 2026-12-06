namespace Contracts;

public sealed record PaymentResponse(
    Guid Id,
    long MerchantId,
    long Amount,
    string Currency,
    long? Fee,
    string Status,
    DateTimeOffset CreatedAt);

/// <summary>What GET /merchants/{id}/payments asks for, checked: <see cref="PaymentListQuery.TryParse"/>.</summary>
/// <param name="From">Created at or after; null: from the first payment.</param>
/// <param name="To">Created before; null: up to now.</param>
/// <param name="After">The page starts after this payment; null: the first page.</param>
public sealed record PaymentListQuery(
    long MerchantId, DateTimeOffset? From, DateTimeOffset? To, string? Status, PaymentListCursor? After, int Limit)
{
    public const int DefaultLimit = 50;
    public const int MaxLimit = 100;

    /// <summary>The query of the request, or the errors of its parameters, by name, for a 400.</summary>
    public static PaymentListQuery? TryParse(
        long merchantId, DateTimeOffset? from, DateTimeOffset? to, string? status, string? cursor, int? limit,
        out Dictionary<string, string[]> errors)
    {
        errors = [];

        if (merchantId <= 0)
            errors["merchantId"] = ["The merchant id must be positive."];

        if (from is { } f && to is { } t && f >= t)
            errors["to"] = ["'to' must be later than 'from'."];

        if (status is not (null or "created" or "authorized" or "captured" or "declined" or "voided"))
            errors["status"] = ["Unknown status: one of created, authorized, captured, declined, voided."];

        PaymentListCursor? after = null;
        if (cursor is not null && (after = PaymentListCursor.TryDecode(cursor)) is null)
            errors["cursor"] = ["The cursor is not one this API gave: take nextCursor of the previous page as it is."];

        if (limit is < 1 or > MaxLimit)
            errors["limit"] = [$"The limit must be from 1 to {MaxLimit}."];

        return errors.Count > 0
            ? null
            : new PaymentListQuery(merchantId, from, to, status, after, limit ?? DefaultLimit);
    }
}

/// <summary>
/// Where the next page starts: the created_at and the id of the last payment of the page before. Opaque to the
/// client, base64url of 24 bytes: the microseconds since 1970 of created_at, the precision of timestamptz, so the
/// cursor names that payment exactly, and the id.
/// </summary>
/// <remarks>
/// The cursor carries no filter: a client that changes from, to or status between pages gets the pages of the new
/// query after that payment, which is what it asked for, and nothing breaks.
/// </remarks>
public sealed record PaymentListCursor(DateTimeOffset CreatedAt, Guid Id)
{
    private const int Length = sizeof(long) + 16;

    public static string Encode(PaymentListCursor cursor)
    {
        Span<byte> bytes = stackalloc byte[Length];
        var microseconds = (cursor.CreatedAt.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / TimeSpan.TicksPerMicrosecond;
        System.Buffers.Binary.BinaryPrimitives.WriteInt64BigEndian(bytes, microseconds);
        cursor.Id.TryWriteBytes(bytes[sizeof(long)..], bigEndian: true, out _);
        return System.Buffers.Text.Base64Url.EncodeToString(bytes);
    }

    /// <summary>The cursor, or null for a string this API did not give: a 400, not a page of something else.</summary>
    public static PaymentListCursor? TryDecode(string value)
    {
        Span<byte> bytes = stackalloc byte[Length + 3];  // room for a too long value to show as one
        var status = System.Buffers.Text.Base64Url.DecodeFromChars(value, bytes, out var read, out var written);
        if (status != System.Buffers.OperationStatus.Done || read != value.Length || written != Length)
            return null;

        var microseconds = System.Buffers.Binary.BinaryPrimitives.ReadInt64BigEndian(bytes);
        var maxMicroseconds = (DateTimeOffset.MaxValue.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / TimeSpan.TicksPerMicrosecond;
        if (microseconds < 0 || microseconds > maxMicroseconds)
            return null;

        var ticks = DateTimeOffset.UnixEpoch.UtcTicks + microseconds * TimeSpan.TicksPerMicrosecond;
        return new PaymentListCursor(new DateTimeOffset(ticks, TimeSpan.Zero), new Guid(bytes[sizeof(long)..Length], bigEndian: true));
    }
}

/// <summary>A page of GET /merchants/{id}/payments; NextCursor is null on the last page.</summary>
public sealed record PaymentPage(IReadOnlyList<PaymentResponse> Items, string? NextCursor)
{
    /// <summary>Consumes up to limit + 1 rows in descending order.</summary>
    public static PaymentPage FromRows(List<PaymentResponse> items, int limit)
    {
        if (items.Count <= limit)
            return new PaymentPage(items, NextCursor: null);

        items.RemoveAt(items.Count - 1);
        var last = items[^1];
        return new PaymentPage(items, PaymentListCursor.Encode(new PaymentListCursor(last.CreatedAt, last.Id)));
    }
}
