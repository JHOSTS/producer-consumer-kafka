using System;
using System.Text.Json.Serialization;

namespace Kafka.Consumer.Console.Models
{
    public class PessoaModel
    {

        [JsonPropertyName("Nome")]
        public string? Nome { get; set; }

        [JsonPropertyName("Idade")]
        public int Idade { get; set; }

        public override string ToString()
        {
            return $"seu nome é: {this.Nome} e sua idade é: {this.Idade}";
        }
    }
}

