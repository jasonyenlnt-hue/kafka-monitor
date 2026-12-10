using System.ComponentModel.DataAnnotations;

namespace KafkaMonitor.Models;

public sealed class ConnectionFormModel
{
    public string Id { get; set; } = "";
    [Required(ErrorMessage = "請輸入連線名稱。")]
    [StringLength(80)]
    public string Name { get; set; } = "";
    [Required(ErrorMessage = "請輸入 Bootstrap Servers。")]
    public string BootstrapServers { get; set; } = "";
    public string SecurityProtocol { get; set; } = "SASL_SSL";
    public string SaslMechanism { get; set; } = "SCRAM-SHA-512";
    public string Username { get; set; } = "";
    public string Password { get; set; } = "";
}
