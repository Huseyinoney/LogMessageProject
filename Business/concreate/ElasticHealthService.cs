using Business.abstracts;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

namespace Business.concreate
{
    public class ElasticHealthService : IElasticHealthService
    {
        private readonly HttpClient _httpClient;
        private readonly string _elasticUrl;

        public ElasticHealthService(HttpClient httpClient, string elasticUrl = "http://localhost:9200")
        {
            _httpClient = httpClient;
            _elasticUrl = elasticUrl;
        }

        public async Task<bool> IsElasticAlive()
        {
            try
            {
                var response = await _httpClient.GetAsync($"{_elasticUrl}/_cluster/health");
                if (!response.IsSuccessStatusCode) return false;

                var content = await response.Content.ReadAsStringAsync();
                using var doc = JsonDocument.Parse(content);
                if (doc.RootElement.TryGetProperty("status", out var status))
                {
                    var statusStr = status.GetString();
                    return statusStr == "green" || statusStr == "yellow";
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
