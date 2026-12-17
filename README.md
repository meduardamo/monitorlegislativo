# monitorlegislativo

Monitoramento de proposições legislativas e organização do output em Google Sheets.
Este repo roda uma coleta principal e depois uma etapa auxiliar de “alinhamento”.

## Arquivos principais
- `monitor_legislativo.py`: rotina principal de monitoramento (entrypoint)
- `alinhamento.py`: rotinas auxiliares (ex.: classificação/alinhamento)
- `.github/workflows/main.yml`: execução automatizada via GitHub Actions
- `requirements.txt`: dependências Python

## Palavras-chave
`palavras_planilha.py`: lê a aba "Lista por cliente" da planilha "Eixo | Escopo e palavras-chave dos clientes" no começo da rodada, guarda a última lista boa e anota as mudanças na aba "Histórico". Palavra nova que passa do limite de resultados numa rodada fica pausada. Arquivo igual nos repositórios DOU, monitorlegislativo e googlenews.
