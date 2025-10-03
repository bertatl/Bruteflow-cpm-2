using System.Threading.Tasks;
using JustEat.StatsD;

namespace Bruteflow.Kafka.Stats
{
    public interface IMetricsPublisher
    {
        Task Increment(long value, string bucket);
        Task Gauge(double value, string bucket);
        Task Timing(long duration, string bucket);
    }

    // Define our own interface to match JustEat.StatsD's functionality
    public interface IStatsPublisher
    {
        void Increment(long value, string bucket);
        void Gauge(double value, string bucket);
        void Timing(long duration, string bucket);
    }

    public class BruteflowStatsDPublisher : IMetricsPublisher
    {
        private readonly IStatsPublisher _stats;

        public BruteflowStatsDPublisher(IStatsPublisher stats)
        {
            _stats = stats;
        }

        public Task Increment(long value, string bucket)
        {
            _stats.Increment(value, bucket);
            return Task.CompletedTask;
        }

        public Task Gauge(double value, string bucket)
        {
            _stats.Gauge(value, bucket);
            return Task.CompletedTask;
        }

        public Task Timing(long duration, string bucket)
        {
            _stats.Timing(duration, bucket);
            return Task.CompletedTask;
        }
    }
}
