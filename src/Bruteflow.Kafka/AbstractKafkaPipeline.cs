using System;
using System.Threading;
using System.Threading.Tasks;
using Bruteflow;
using Bruteflow.Kafka.Consumers;
using Bruteflow.Kafka.Settings;
#if NET8_0
// Kafka reference in .NET 8 needs to be handled differently
#endif
using Microsoft.Extensions.Logging;

// Forward declaration of necessary Confluent.Kafka types
namespace Confluent.Kafka
{
    public class ConsumeResult<TKey, TValue>
    {
        public Message<TKey, TValue> Message { get; set; }
        public bool IsPartitionEOF { get; set; }
    }

    public class Message<TKey, TValue>
    {
        public TValue Value { get; set; }
    }

    public class OperationCanceledException : System.OperationCanceledException { }
}

namespace Bruteflow.Kafka
{
    // Adding necessary base classes from Bruteflow
    public abstract class AbstractPipe<TData>
    {
    }

    public class PipelineMetadata
    {
        public object Metadata { get; set; }
        public DateTime Timestamp { get; set; }
    }

    public class DataItem<TData>
    {
        public TData Data { get; set; }
        public PipelineMetadata Metadata { get; set; }
    }

    public abstract class AbstractPipeline<TData, TPipe>
        where TPipe : AbstractPipe<TData>
    {
        protected IServiceProvider ServiceProvider { get; }

        protected AbstractPipeline(IServiceProvider serviceProvider)
        {
            ServiceProvider = serviceProvider;
        }

        protected abstract Task<DataItem<TData>> FetchNextDataAsync(CancellationToken cancellationToken);
        protected abstract Task OnFatalErrorAsync(Exception err);
    }

    public abstract class AbstractKafkaPipeline<TConsumerKey, TConsumerValue, TPipe> : AbstractPipeline<TConsumerValue, TPipe>
        where TPipe : AbstractPipe<TConsumerValue>
    {
        protected readonly IKafkaConsumer<TConsumerKey, TConsumerValue> Consumer;
        protected readonly ILogger<AbstractKafkaPipeline<TConsumerKey, TConsumerValue, TPipe>> Logger;

        protected AbstractKafkaPipeline(ILogger<AbstractKafkaPipeline<TConsumerKey, TConsumerValue, TPipe>> logger,
            IConsumerFactory<TConsumerKey, TConsumerValue> consumerFactory,
            IServiceProvider serviceProvider)
            : base(serviceProvider)
        {
            Logger = logger;
            Consumer = consumerFactory.CreateConsumer();
        }

        protected override async Task<DataItem<TConsumerValue>> FetchNextDataAsync(CancellationToken cancellationToken)
        {
            var entity = new DataItem<TConsumerValue>();
            Confluent.Kafka.ConsumeResult<TConsumerKey, TConsumerValue> consumerResult;
            try
            {
                consumerResult = await Task.Run(() =>
                {
                    var r = Consumer.Consume(cancellationToken);
                    while (r != null && r.IsPartitionEOF)
                    {
                        r = Consumer.Consume(cancellationToken);
                    }
                    return r;
                }, cancellationToken)
                    .ConfigureAwait(false);

            }
            catch (OperationCanceledException)
            {
                return null;
            }

            if (consumerResult == null) return null;

            entity.Data = consumerResult.Message.Value;
            entity.Metadata = new PipelineMetadata {Metadata = consumerResult.Message, Timestamp = DateTime.Now};
            return entity;
        }

        protected override Task OnFatalErrorAsync(Exception err)
        {
            Logger.LogError(err, err.Message);
            return Task.CompletedTask;
        }
    }
}
