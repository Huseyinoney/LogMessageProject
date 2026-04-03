using Business.abstracts;
using System.Text.Json;

namespace Business.concreate
{
    public class LogstashHealthService : ILogstashHealthService
    {
        private readonly HttpClient _httpClient;
        private readonly string _logstashUrl;

        public LogstashHealthService(HttpClient httpClient, string logstashUrl = "http://localhost:9600")
        {
            _httpClient = httpClient;
            _logstashUrl = logstashUrl;
        }

        public async Task<bool> IsLogstashAlive()
        {
            try
            {
                var response = await _httpClient.GetAsync($"{_logstashUrl}/_node/pipelines");
                if (!response.IsSuccessStatusCode) return false;

                var content = await response.Content.ReadAsStringAsync();
                using var doc = JsonDocument.Parse(content);
                if (doc.RootElement.TryGetProperty("pipelines", out var pipelines))
                {
                    foreach (var pipeline in pipelines.EnumerateObject())
                    {
                        if (pipeline.Value.TryGetProperty("status", out var status))
                        {
                            if (status.GetString() != "running")
                                return false;
                        }
                    }
                    return true;
                }
                return false;
            }
            catch
            {
                return false;
            }
        }
    }
}
