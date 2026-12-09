# Especificação de Requisitos Normativos: Tempo de Captura, Sessão e Sequência (Frente B2 / Squad TRA-2)

Este documento consolida e formaliza as regras de **tempo de captura, sessão, sequência e proveniência temporal**

---

## 1. Requisitos de Tempo de Captura (`captured_at` e `published_at`)

### REQ-TMP-01: Origem Única do Relógio na Captura
* **Descrição:** Todo dado de sinal (quadro de vídeo ou bloco de áudio) deve ser carimbado na Camada 1 no exato instante em que é capturado pelo dispositivo físico, e **não** no momento em que o software consumidor ou o barramento o recebe.
* **Formato Obrigatório:** String no padrão **ISO 8601 em UTC com precisão de milissegundos** (ex.: `"2026-09-23T14:29:59.870Z"`).
* **Semântica por Tipo de Sinal:**
  * **Vídeo (`ods.p4.frame`):** `captured_at` representa o instante de aquisição do quadro pelo sensor.
  * **Áudio (`ods.p5.audio_chunk`):** `captured_at` representa o instante de **início** do bloco de áudio (`duration_ms` define sua extensão).

### REQ-TMP-02: Base de Tempo Unificada entre Áudio e Vídeo
* **Descrição:** Os produtores `P4` (vídeo) e `P5` (áudio) devem operar sobre a mesma base de tempo (relógio sincronizado do sistema), garantindo que eventos multimodais (ex.: fala e ação visual) possam ser correlacionados com precisão nas camadas superiores.
* **Persistência da Tolerância:** O alinhamento temporal entre áudio e vídeo deve sobreviver à gravação (`P6`), à reprodução acelerada (`speed_factor != 1.0`), à busca (`SEEK`) e à troca entre fonte ao vivo e replay.

### REQ-TMP-03: Imutabilidade e Propagação de `captured_at`
* **Descrição:** Ao processar um sinal ou derivar um evento, os componentes das Camadas 2 e 3 devem copiar e preservar o `captured_at` original da Camada 1, nunca o substituindo pelo relógio atual de processamento.
* **Regras de Derivação:**
  * **Eventos por quadro ou trecho (`EV-SINAL`):** Mantêm o `captured_at` do quadro (`P4`) ou do início do trecho (`start_at` em `ods.i4.sign`, `ods.i4.facial_marker` e `ods.i5.transcript`).
  * **Eventos derivados de múltiplos sinais (`EV-SERVIÇO`):** Devem assumir o `captured_at` do sinal **mais antigo** que originou a ocorrência.
  * **Métricas agregadas (`ods.s5.zone_metrics`, `ods.s5.event_metrics`):** Devem assumir `captured_at = window_end_at` (o instante de fechamento da janela de agregação).
  * **Exceções sem sinal:** Mensagens de comando (`CMD`), resposta (`RPL`), calibração estática (`ods.i3.calibration`) e publicação de artefato (`ods.artifact.published`) **não** possuem `captured_at`.

### REQ-TMP-04: Preservação do Tempo Histórico em Gravação e Replay (`P6`)
* **Descrição:** Durante a gravação (`RECORDING`), o `P6` deve persistir o `captured_at` original de cada quadro e bloco de áudio. Durante o replay, o `P6` deve republicar os metadados preservando o `captured_at` histórico original da gravação (enquanto `published_at` reflete o instante atual da reprodução no barramento).

### REQ-TMP-05: Cálculo Padronizado de Latência (Observabilidade)
* **Descrição:** Todo evento no barramento deve preencher `published_at` (instante UTC de publicação no broker) além de `captured_at`.
* **Métrica Normativa:** A latência de processamento ponta a ponta de qualquer mensagem é definida estritamente por:
  $$\text{Latência} = \text{published\_at} - \text{captured\_at}$$

---

## 2. Requisitos de Sessão (`session_id` e `ods.session.started`)

### REQ-SES-01: Separação entre Tempo de Captura e Sessão de Execução
* **Descrição:** O sistema deve distinguir o tempo físico do sinal (`captured_at`) do contexto contínuo de execução (`session_id`). Uma sessão representa um fluxo contínuo e monotônico de captura ou reprodução sob uma única base de tempo.
* **Identificador:** `session_id` é um **UUID v4** obrigatório no envelope de todos os eventos dos perfis `EV-SINAL` e `EV-SERVIÇO` (exceto `ods.i3.calibration` e `ods.artifact.published`).

### REQ-SES-02: Anúncio Explícito de Início e Mudança de Sessão (`ods.session.started`)
* **Descrição:** Toda nova sessão deve ser anunciada no barramento por meio do evento `ods.session.started` (perfil `EV-SINAL`, sem `artifact_version`).
* **Gatilhos Obrigatórios de Emissão:**
  * **Modo `LIVE`:** Emitido por `P4` e `P5` ao iniciar a captura ao vivo (`reason: "START"`) ou após reconexão de dispositivo (`reason: "RECONNECT"`).
  * **Modo `REPLAY`:** Emitido por `P6` sempre que houver início (`START`), salto na linha do tempo (`SEEK`), reinício de ciclo (`LOOP`) ou reinicialização (`RESTART`).
* **Regra de Não Retrocesso Silencioso:** Operações de `SEEK`, `LOOP` ou `RESTART` em `P6` **nunca** podem fazer o relógio ou os contadores retrocederem dentro de um mesmo `session_id`; elas devem obrigatoriamente encerrar a sessão vigente e emitir um novo `ods.session.started` com um novo `session_id`, referenciando o anterior em `previous_session_id`.

### REQ-SES-03: Reinicialização de Estado nos Consumidores
* **Descrição:** Todo componente que mantém estado temporal ou algorítmico entre quadros/eventos (obrigatoriamente **I2**, **S1**, **S2**, **S4**, **S5** e **B4**) deve assinar `ods.session.started`.
* **Comportamento Exigido:** Ao receber `ods.session.started`, o componente deve zerar imediatamente seus buffers de estado volátil, janelas de debounce/persistência, rastros ativos (`track_id` em `I2` é válido apenas dentro de `source_id + session_id`) e acumuladores da sessão anterior, evitando contaminação cruzada ou falsos eventos causados por saltos temporais.

---

## 3. Requisitos de Sequência e Ordenação (`sequence` e `frame_index`)

### REQ-SEQ-01: Contador Monotônico por Produtor e Sessão (`sequence`)
* **Descrição:** Todo evento trafegado no barramento deve conter o campo `sequence` (inteiro $\ge 0$) no envelope comum.
* **Regra de Incremento:** O contador `sequence` é mantido de forma independente por cada par `(producer, session_id)`, iniciando obrigatoriamente em **`0`** no início da sessão e incrementando de **`1` em `1`** a cada evento publicado por aquele produtor naquela sessão.

### REQ-SEQ-02: Detecção de Perda de Mensagens (Observabilidade)
* **Descrição:** Consumidores devem utilizar o campo `sequence` para ordenar eventos de um mesmo produtor/sessão e detectar perdas de pacotes ou quedas de processamento.
* **Critério de Falha:** Qualquer lacuna numérica na sequência recebida dentro de um mesmo `(producer, session_id)` (ex.: receber `sequence: 41` e em seguida `sequence: 43`) caracteriza perda de captura/processamento e deve ser contabilizada nas métricas de observabilidade da sessão.

### REQ-SEQ-03: Contadores de Quadro e Bloco na Camada 1 (`frame_index` e `chunk_index`)
* **Descrição:** Na camada de aquisição e streaming:
  * `P4` (e `P6` em replay) deve numerar cada quadro sequencialmente através de `frame_index` (inteiro $\ge 0$), zerado a cada `ods.session.started`.
  * `P5` (e `P6` em replay) deve numerar cada bloco de áudio através de `chunk_index` (inteiro $\ge 0$), zerado a cada `ods.session.started`.
* **Chave de Correlação Intra-Quadro:** Os componentes das Camadas 2 e 3 (`I1`, `I2`, `I4`, `I6`, `I7`, `I8`, `I9`, `S1`, `S2`) devem repassar o `frame_index` exato no payload. A tupla `(source_id, session_id, frame_index, detection_id)` constitui a chave determinística oficial para o serviço `S2` casar observações independentes do mesmo quadro (ex.: unir a conformidade de EPI de `I9` ao rastro de `I2`).

### REQ-SEQ-04: Publicação Consolidada por Quadro
* **Descrição:** Componentes que operam por quadro (`I1`, `I2`, `I4`, `I9`, `S1`) devem emitir **exatamente uma mensagem por quadro processado** contendo o array completo de itens (mesmo que vazio `[]`), garantindo que `sequence` e `frame_index` mantenham correspondência previsível e evitando explosão de mensagens por objeto detectado.

---

## 4. Requisitos de Proveniência e Rastreabilidade no Envelope

Para que qualquer evento ou métrica seja auditável e reproduzível, a frente `B2` exige o preenchimento rigoroso dos metadados de origem no envelope de 13 campos:

| Campo | Tipo | Regra Normativa |
| :--- | :--- | :--- |
| **`message_id`** | `UUID v4` | Identidade única da mensagem gerada pelo publicador; usada para deduplicação no consumo e idempotência de comandos. |
| **`producer`** | `string` | Identificador oficial do componente, aplicação ou frente que emitiu a mensagem (ex.: `"P4"`, `"I2"`, `"S2"`). |
| **`source_id`** | `string` | Identificador do dispositivo físico de origem (ex.: `"cam0"`, `"mic0"`). Em fusão multi-fonte (`S2`), indica a fonte principal (as demais vão em `source_ids` no payload). |
| **`session_id`** | `UUID v4` | Identificador da sessão vigente anunciada por `ods.session.started`. |
| **`sequence`** | `integer` | Número sequencial crescente do `producer` dentro do `session_id` atual. |
| **`captured_at`** | `datetime` | Timestamp UTC ISO 8601 da captura original do sinal na Camada 1. |
| **`published_at`** | `datetime` | Timestamp UTC ISO 8601 da publicação da mensagem no barramento. |
| **`artifact_version`** | `string` | Versão imutável do artefato que influenciou a saída (modelo ONNX/TensorRT, calibração, zonas, regras ou léxico). |

---

## 5. Critérios de Aceitação e Verificação (Interface com `B4` e `B1`)

1. **Validação Estática no Publicador (`B1`):** Nenhuma mensagem pode ser publicada no barramento sem passar pelo validador de JSON Schema incorporado no publicador, que verifica a presença e tipagem de `captured_at`, `published_at`, `session_id` e `sequence` conforme o perfil do contrato (`EV-SINAL` ou `EV-SERVIÇO`).
2. **Teste de Replay Determinístico (`P6` / `B4`):** Ao reproduzir uma gravação (`recording_id`) via `ods.p6.replay.command` em pipeline de CI, os componentes consumidores devem produzir saídas determinísticas, reiniciando estados corretamente a cada comando `SEEK`, `LOOP` ou `RESTART`.
