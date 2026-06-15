using Business.abstracts;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

namespace Business.concreate
{
    public class KibanaHealthService : IKibanaHealthService
    {
        private readonly HttpClient _httpClient;
        private readonly string _kibanaUrl;

        public KibanaHealthService(HttpClient httpClient, string kibanaUrl = "http://localhost:5601")
        {
            _httpClient = httpClient;
            _kibanaUrl = kibanaUrl;
        }

        public async Task<bool> IsKibanaAlive()
        {
            try
            {
                var response = await _httpClient.GetAsync($"{_kibanaUrl}/api/status");
                if (!response.IsSuccessStatusCode) return false;

                var content = await response.Content.ReadAsStringAsync();
                using var doc = JsonDocument.Parse(content);

                if (doc.RootElement.TryGetProperty("status", out var status) &&
                    status.TryGetProperty("overall", out var overall) &&
                    overall.TryGetProperty("level", out var level))
                {
                    var value = level.GetString();
                    return value == "available" || value == "degraded";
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
