using Business.abstracts;
using DataAccess.Dto;
using DataAccess.Dto.BaseLog;

namespace WebAPI.APIBackgroundService
{
    public class BlockingCollectionBackgroundService : BackgroundService
    {
        private readonly IBlockingCollection<BaseLogDTO> queue;
        private readonly IProducerService producerService;

        public BlockingCollectionBackgroundService(IBlockingCollection<BaseLogDTO> queue, IProducerService producerService)
        {
            this.queue = queue;
            this.producerService = producerService;
        }
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var item = await queue.DeleteFromCollection(stoppingToken);
                await producerService.ProduceAsync(item.MessageSource, item);
            }
        }
    }
}
