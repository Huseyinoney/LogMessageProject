using DataAccess.Dto;
using DataAccess.Dto.BaseLog;

namespace Business.abstracts
{
    public interface IProducerService
    {
        // public Task<bool> ProduceAsync(string topic , BaseLogDTO baseLogDTO);
        //public Task<bool> ProduceBatchAsync(string topic, List<BaseLogDTO> logs);
         Task<List<BaseLogDTO>> ProduceBatchAsync(string topic, List<BaseLogDTO> logs);
    }
}
