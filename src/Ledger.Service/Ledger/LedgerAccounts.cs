using System.Globalization;

namespace Ledger.Service.Ledger;

/// <summary>Account ids. The same format is built in SQL in <see cref="LedgerWriter"/>.</summary>
public static class LedgerAccounts
{
    /// <summary>
    /// Every account id the methods below can build, as a regular expression of Postgres, for the check of the names in
    /// /invariants. The partition has no upper limit, for the reason given at <see cref="MerchantSubAccounts"/>.
    /// </summary>
    public const string KnownFormat = "^(merchant:[1-9][0-9]*(:p(0|[1-9][0-9]*))?|(clearing|fee):p(0|[1-9][0-9]*))$";

    /// <summary>
    /// What the ledger owes a merchant, one sub-account per Kafka partition its payments came from: one for most merchants,
    /// several for a large merchant, whose payments are spread over the partitions (Topics.PaymentsCapturedKey).
    /// Each sub-account has one writer, the consumer of its partition. The merchant's balance is their sum.
    /// </summary>
    public static string Merchant(long merchantId, int partition) =>
        string.Create(CultureInfo.InvariantCulture, $"merchant:{merchantId}:p{partition}");

    /// <summary>
    /// The one account a merchant had before the sub-accounts. The ledger is append-only, and the postings already booked
    /// to it stay there.
    /// </summary>
    public static string MerchantBeforeSubAccounts(long merchantId) =>
        string.Create(CultureInfo.InvariantCulture, $"merchant:{merchantId}");

    /// <summary>
    /// The ids of all the sub-accounts of a merchant, whatever the partition, as a range in byte order: From included, To
    /// not ('q' follows 'p'). Not a list of partitions 0 to 7: the writer books to the partition a message came from, and
    /// the money in the partitions of a topic that has grown would be missing from the balance.
    /// </summary>
    public static (string From, string To) MerchantSubAccounts(long merchantId) => (
        string.Create(CultureInfo.InvariantCulture, $"merchant:{merchantId}:p"),
        string.Create(CultureInfo.InvariantCulture, $"merchant:{merchantId}:q"));

    /// <summary>Money received from the acquirer, one sub-account per Kafka partition.</summary>
    public static string Clearing(int partition) =>
        string.Create(CultureInfo.InvariantCulture, $"clearing:p{partition}");

    /// <summary>
    /// The number after the last ":p" of an account id; null if there is none. Says nothing about the rest of the id:
    /// build the id from the partition and compare.
    /// </summary>
    public static int? PartitionOf(string accountId)
    {
        var at = accountId.LastIndexOf(":p", StringComparison.Ordinal);

        return at >= 0 && int.TryParse(accountId.AsSpan(at + 2), NumberStyles.None, CultureInfo.InvariantCulture, out var partition)
            ? partition
            : null;
    }

    /// <summary>Platform fee income, one sub-account per Kafka partition. The total is their sum.</summary>
    public static string Fee(int partition) =>
        string.Create(CultureInfo.InvariantCulture, $"fee:p{partition}");
}
