# Relatório de EDA

| Descoberta | Coluna | Tratamento proposto |
| --- | --- | --- |
| Chave duplicada | id | Manter versão mais recente |
| Marcadores de nulo | nm_cliente, email, vl_renda | Converter para NULL |
| Data inválida | dt_nascimento | Quarantine |
| Falha de conversão | vl_renda | Quarantine |
| Renda negativa | vl_renda | Quarantine |
| Domínio desconhecido | st_cliente | Quarantine |
| E-mail inválido | email | Quarantine |
| Renda ausente | vl_renda | Permitir NULL |
