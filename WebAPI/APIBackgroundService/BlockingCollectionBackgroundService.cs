using Business.abstracts;
using Business.concreate;
using DataAccess.Dto;

namespace WebAPI.APIBackgroundService
{
    public class BlockingCollectionBackgroundService : BackgroundService
    {
        private readonly IBlockingCollection<ProducerDto> queue;
        private readonly IProducerService producerService;

        public BlockingCollectionBackgroundService(IBlockingCollection<ProducerDto> queue, IProducerService producerService)
        {
            this.queue = queue;
            this.producerService = producerService;
        }
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var item = await queue.DeleteFromCollection(stoppingToken);
                await producerService.ProduceAsync(item.topic, item);
            }
        }
    }
}
