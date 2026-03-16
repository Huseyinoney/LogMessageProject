using Business.abstracts;
using DataAccess.Dto;
using DataAccess.Dto.BaseLog;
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
    public class BlockingCollectionService : IBlockingCollection<BaseLogDTO>
    {
        private readonly Channel<BaseLogDTO> queue;
        public BlockingCollectionService(IConfiguration configuration)
        {
            int.TryParse(configuration["QueueCapacity"], out int capacity);

            BoundedChannelOptions options = new(capacity)
            {
                FullMode = BoundedChannelFullMode.DropOldest
            };
            queue = Channel.CreateBounded<BaseLogDTO>(capacity);
        }

        public async ValueTask AddCollection(BaseLogDTO baseLogDTO)
        {
            await queue.Writer.WriteAsync(baseLogDTO);
        }

        public  ValueTask<BaseLogDTO> DeleteFromCollection(CancellationToken cancellationToken)
        {
            var item = queue.Reader.ReadAsync(cancellationToken);
            return item;
          
        }
    }
}
