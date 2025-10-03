using Bruteflow.Kafka.Consumers.Abstract;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using System.Dynamic;

namespace Bruteflow.Kafka.Tests.Pipeline.EventsIncoming
{
public class PipelineConsumerFactory : AbstractConsumerFactory<Ignore, ExpandoObject>
    {
        public PipelineConsumerFactory(ILogger<PipelineConsumerFactory> logger,
            ConsumerSettingsTestEvents settings,
            IDeserializer<ExpandoObject> valueDeserializer)
            : base(logger, settings, valueDeserializer)
        {
        }
    }
}
