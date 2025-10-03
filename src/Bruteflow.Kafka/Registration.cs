using System;
using Bruteflow;
using Bruteflow.Kafka.Consumers;
using Bruteflow.Kafka.Settings;
using Bruteflow.Kafka.Stats;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Newtonsoft.Json.Linq;

// Define Ignore type to replace the missing one from Confluent.Kafka
namespace Bruteflow.Kafka
{
    /// <summary>
    /// Replacement for Confluent.Kafka.Ignore type
    /// </summary>
    public class Ignore { }

    /// <summary>
    /// Represents the context in which serialization/deserialization occurs
    /// </summary>
    public class SerializationContext
    {
        /// <summary>
        /// The component within Confluent.Kafka that is calling the serializer.
        /// </summary>
        public enum ComponentType
        {
            /// <summary>
            /// Unknown
            /// </summary>
            Unknown,

            /// <summary>
            /// Producer
            /// </summary>
            Producer,

            /// <summary>
            /// Consumer
            /// </summary>
            Consumer
        }

        /// <summary>
        /// The type of the message component being serialized.
        /// </summary>
        public enum MessageComponentType
        {
            /// <summary>
            /// Unknown
            /// </summary>
            Unknown,

            /// <summary>
            /// Key
            /// </summary>
            Key,

            /// <summary>
            /// Value
            /// </summary>
            Value,

            /// <summary>
            /// Header
            /// </summary>
            Header
        }
    }

    /// <summary>
    /// Interface for deserializing Kafka message values
    /// </summary>
    public interface IDeserializer<T>
    {
        /// <summary>
        /// Deserialize a message value.
        /// </summary>
        /// <param name="data">The binary data to deserialize.</param>
        /// <param name="isNull">Whether the data is null.</param>
        /// <param name="context">Context relevant to the deserialize operation.</param>
        /// <returns>The deserialized value.</returns>
        T Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context);
    }

    /// <summary>
    /// Interface for serializing Kafka message values
    /// </summary>
    public interface ISerializer<T>
    {
        /// <summary>
        /// Serialize a value.
        /// </summary>
        /// <param name="data">The value to serialize.</param>
        /// <param name="context">Context relevant to the serialize operation.</param>
        /// <returns>The serialized data.</returns>
        byte[] Serialize(T data, SerializationContext context);
    }
}

namespace Bruteflow.Kafka
{
    public static class Registration
    {
        private static bool _singletonRegistered = false;

        /// <summary>
        /// Register pipeline which reads JSON events
        /// </summary>
        /// <param name="services"></param>
        /// <param name="action"></param>
        public static void AddBruteflowKafkaPipelines(this IServiceCollection services, Action<PipelineRegister> action)
        {
            if (!_singletonRegistered)
            {
                services.AddSingleton<IMetricsPublisher, SilentStatsDPublisher>();
                services.AddSingleton<IDeserializer<JObject>, Deserializers.ValueDeserializerToJObject>();
                services.AddSingleton<ISerializer<JObject>, Serializers.ValueSerializerJObjectToJsonString>();

                _singletonRegistered = true;
            }

            var register = new PipelineRegister(services);
            action(register);
        }

        public class PipelineRegister
        {
            private readonly IServiceCollection _services;

            protected internal PipelineRegister(IServiceCollection services)
            {
                _services = services;
            }

            public void Pipeline<TPipeline, TInput, TPipe, TRoutines, TConsumeFactory, TConsumerSettings>(TConsumerSettings settings)
                where TPipeline : AbstractPipeline<TInput, TPipe>
                where TPipe : AbstractPipe<TInput>
                where TRoutines : class
                where TConsumeFactory : class, IConsumerFactory<Ignore, TInput>
                where TConsumerSettings : AbstractKafkaConsumerSettings
            {
                _services.AddScoped<TPipeline>();
                _services.AddScoped<TPipe>();
                _services.AddScoped<TRoutines>();
                _services.AddScoped<TConsumeFactory>();

                _services.AddSingleton(settings);
            }
        }
    }
}
