namespace KafkaMonitor.Services;

public sealed class ClusterSelectionState
{
    public string SelectedClusterId { get; private set; } = "";
    public event Action? Changed;

    public void Select(string id)
    {
        if (SelectedClusterId == id)
        {
            return;
        }

        SelectedClusterId = id;
        Changed?.Invoke();
    }
}
