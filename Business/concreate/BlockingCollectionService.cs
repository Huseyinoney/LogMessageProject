using Business.abstracts;
using DataAccess.Dto;
using Microsoft.Extensions.Configuration;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace Business.concreate
{
    public class BlockingCollectionService : IBlockingCollection<ProducerDto>
    {
        private readonly Channel<ProducerDto> queue;
        public BlockingCollectionService(IConfiguration configuration)
        {
            int.TryParse(configuration["QueueCapacity"], out int capacity);

            BoundedChannelOptions options = new(capacity)
            {
                FullMode = BoundedChannelFullMode.Wait
            };
            queue = Channel.CreateBounded<ProducerDto>(capacity);
        }

        public async ValueTask AddCollection(ProducerDto producerDto)
        {
            await queue.Writer.WriteAsync(producerDto);
        }

        public ValueTask<ProducerDto> DeleteFromCollection(CancellationToken cancellationToken)
        {
            var item = queue.Reader.ReadAsync(cancellationToken);
            return item;
        }
    }
}
