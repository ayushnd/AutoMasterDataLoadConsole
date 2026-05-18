using System.Text.Json.Serialization;

namespace AutoMasterDataLoadConsole.Models;

public sealed class DealRecord
{
    public string? SourceName { get; set; }

    public DateTime LoadDate { get; set; }

    public string? DealId { get; set; }

    public string? DealerId { get; set; }

    public string? Customer { get; set; }

    public string? FirstName { get; set; }

    public string? LastName { get; set; }

    public string? MiddleName { get; set; }

    public string? MobileNumber { get; set; }

    public string? Email { get; set; }

    public string? ZipCode { get; set; }

    public string? Vin { get; set; }

    public string? TransactionType { get; set; }

    public string? VerifyingNewVin { get; set; }

    public string? StartDate { get; set; }

    public string? EndDate { get; set; }

    public string? SendEmail { get; set; }

    public string? TermType { get; set; }

    public string? Term { get; set; }

    public string? IsCdw { get; set; }

    public string? IsCpi { get; set; }

    public string? IsMonitoring { get; set; }

    public string? AutoInsPolicyNumber { get; set; }

    public string? AutoInsCarrierName { get; set; }

    public string? MetaData { get; set; }
}
