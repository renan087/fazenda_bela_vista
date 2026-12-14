# Base de endereços do Brasil (`enderecos_br.sqlite.gz`)

Ruas, bairros, cidades e CEPs usados na busca de endereço, para não depender de outro site.

- Origem: [cep-geodata-br](https://github.com/edumartinsrib/cep-geodata-br), versão de 18/11/2026, que junta:
  - IBGE. Censo Demográfico 2022: Cadastro Nacional de Endereços para Fins Estatísticos (CNEFE). Rio de Janeiro: IBGE, 2024.
  - Mucelli Rezende Oliveira, Eduardo. CEP Aberto, 2014. <https://www.cepaberto.com/>. Dados de 17/11/2026.
- Licença desta base: [Open Database License (ODbL) 1.0](https://opendatacommons.org/licenses/odbl/1.0/). Quem republicar precisa citar as duas fontes e manter a mesma licença.
- O que mudou em relação à origem: só os campos de busca foram mantidos, e os nomes que vinham em maiúsculas e sem acento foram acertados.

Para atualizar: baixar a versão nova da origem e rodar `python scripts/gerar_base_enderecos.py <pasta>/data/ceps`.
Só guarda nomes de ruas e CEPs: não tem dado de pessoa, número de casa nem coordenada.
