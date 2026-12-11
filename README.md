# B2 — Medição de latência Kafka

Este projeto mede o tempo entre a publicação de uma mensagem de teste e o
recebimento da resposta correspondente nos fluxos Kafka que o B4 consegue
acionar. O conteúdo da resposta não é validado: a correlação serve apenas para
associar a resposta ao pedido enviado.

O relatório `results/relatorio_latencia.csv` registra uma medição por fluxo e
barramento, incluindo o tempo em milissegundos. Os fluxos são executados nos
dois brokers configurados: `nuvem` e `jetson`.

## Executar localmente

```powershell
python -m pip install -r requirements.txt
$env:ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS = "34.66.235.91:9093"
$env:ODS_KAFKA_JETSON_BOOTSTRAP_SERVERS = "172.18.4.56:9093"
$env:ODS_TEST_SOURCE_ID = "<source_id de teste cadastrado no ZONES do S1>"
python run_latency.py
```

`ODS_TEST_SOURCE_ID` é necessário para medir o fluxo do S1. Sem ele, o fluxo é
registrado como `BLOQUEADO`; os demais continuam. Configure endereços de teste
ou staging, nunca brokers de produção. Os tópicos de entrada e saída precisam
existir, e as credenciais precisam de permissão de leitura e escrita.

Para Kafka gerenciado com SASL/TLS, também podem ser configuradas as variáveis:

```powershell
$env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
$env:KAFKA_SASL_MECHANISM = "PLAIN"
$env:KAFKA_SASL_USERNAME = "<usuario>"
$env:KAFKA_SASL_PASSWORD = "<senha>"
$env:KAFKA_SSL_CA_LOCATION = "C:\certs\kafka-ca.pem"
```

Os tempos máximos de espera por atribuição de partição e resposta são
configuráveis por `ODS_KAFKA_READY_TIMEOUT_SECONDS` (30 s) e
`ODS_KAFKA_REPLY_TIMEOUT_SECONDS` (45 s).

## O que é medido

A medição começa imediatamente antes de publicar a requisição e termina quando
uma resposta correlacionada é recebida. Preparação do consumidor, conexão e
atribuição de partição não entram no tempo. O cliente usa relógio monotônico;
falhas de publicação e respostas ausentes são registradas no CSV sem latência.

O executor mede I2, I9, P6, P7, S1, S2, S3, S4, S5 e S6, os fluxos de entrada e
saída Kafka cobertos pelas suítes atuais do B4. Componentes acionados por mídia,
sem contrato Kafka de entrada ou sem fluxo de resposta correlacionável não são
medidos.

O projeto também pode rodar em container:

```powershell
docker build -t b2-latency .
docker run --rm `
  -e ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS `
  -e ODS_KAFKA_JETSON_BOOTSTRAP_SERVERS `
  -e ODS_TEST_SOURCE_ID `
  -v "${PWD}\results:/app/results" `
  b2-latency
```

Se executado no Cloud Run Jobs, configure conectividade de rede até os brokers
e monte/inclua um destino persistente para o CSV; o filesystem do container é
efêmero.
