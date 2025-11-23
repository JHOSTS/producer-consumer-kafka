using Microsoft.Extensions.Hosting;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using System.Text.Json.Nodes;
using System.Text.Json;
using Kafka.Consumer.Console.Models;

namespace Kafka.Consumer.Console
{
    public class ConsumerService : BackgroundService
    {
        private readonly IConsumer<Ignore, string> _consumer;
        private readonly ILogger<ConsumerService> _logger;
        private readonly ConsumerConfig _consumerConfig;
        private readonly ParametersModel _parameters;

        public ConsumerService(ILogger<ConsumerService> logger)
        {
            _parameters = new ParametersModel();
            _logger = logger;
            _consumerConfig = new ConsumerConfig
            {
                BootstrapServers = _parameters.BootstrapServers,
                GroupId = _parameters.GroupId,
                AutoOffsetReset = AutoOffsetReset.Earliest //só o primeiro lê, depois ela é marcada como lida no broker
            };

            _consumer = new ConsumerBuilder<Ignore, string>(_consumerConfig).Build();
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _logger.LogInformation("Aguardando mensagem...");

            _consumer.Subscribe(_parameters.TopicName);

            while (!stoppingToken.IsCancellationRequested)
            {
                await Task.Run(() => 
                {
                    var result = _consumer.Consume(stoppingToken); //tempo para pegar uma nova requisição
                    var pessoa = JsonSerializer.Deserialize<PessoaModel>(result.Message.Value);
                    _logger.LogInformation($"Mensagem recebida: {result.Message.Value} / {_parameters.TopicName} / {_parameters.GroupId}.");
                    _logger.LogInformation(pessoa.ToString());
                });
            }
        }

        public override Task StopAsync(CancellationToken stoppingToken)
        {
            _consumer.Close();
            _logger.LogInformation("Consumo finalizado, conexão fechada.");
            return Task.CompletedTask;
        }
    }
}