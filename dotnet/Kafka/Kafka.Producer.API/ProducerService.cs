using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Kafka.Producer.API;
using System.Text.Json;
using Kafka.Producer.API.Models;

namespace Kafka.Producer.API
{
    public class ProducerService
    {
        private readonly IConfiguration _configuration;
        private readonly ProducerConfig _producerconfig;
        private readonly ILogger<ProducerService> _logger;

        public ProducerService(IConfiguration configuration, ILogger<ProducerService> logger)
        {
            _configuration = configuration;
            _logger = logger;
            _producerconfig = new ProducerConfig
            {
                BootstrapServers = _configuration.GetValue<string>("KafkaConfig:BootstrapServers")
            };
        }
            public async Task<string> SendMessage(PessoaModel pessoa)
            {
                var topic = _configuration.GetValue<string>("KafkaConfig:Topic");

                try{
                    using(var producer = new ProducerBuilder<Null, string> (_producerconfig).Build())
                    {
                        var message = JsonSerializer.Serialize(pessoa);
                        var result = await producer.ProduceAsync(topic: topic, new Message<Null, string> { Value = message });
                        _logger.LogInformation($"Menssagem enviada {topic}: {message}. {result.Status.ToString()}");
                        return result.Status.ToString() + " - " + message;
                    }
                }
                catch(Exception ex)
                {
                    _logger.LogError($"Erro ao enviar menssagem.");
                    return ex.Message;
                }
            }
    }
}
