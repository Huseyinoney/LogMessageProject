using DataAccess.Dto;

namespace Business.abstracts
{
    public interface IProducerService
    {
        public Task ProduceAsync(string topic , ProducerDto producerDto);
    }
}
