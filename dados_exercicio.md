# Exercicio: Captura de dados
## Orientações:

-Este exercicio deve ser criado na pasta `saulo/mba/eml41`
-Este exercicio não tem relacao alguma com o projeto ENADE.
-Este exercicio tem como foco  treinar airflow, docker (talvez docker composer e Terraform), github action, e principalmente projetar custos na AWS para armazenar dados.

-O foco do projeto é calcular o custo anual dos servicos de armazenamento na AWS (hot, cold, warm) e deve seguir os seguintes pontos: 

1o. Aumentar a volumetria em 100x.
2o. O processo criado é executado 1 vez por dia.
3o. O dado deixará de ser acessado em 6 meses, porém é necessário armazenar por 1 ano.


### Voce tem acesso a um  arquivo (pokemon.txt). Neste arquivo consta URLs da API do Pokémon. 
### O conteudo da primeira URL pode ser analisado em "pokemon_1.json" para auxiliar no entendimento da estrutura do arquivo.


### Voce deverá processar esse arquivo, salvar cada informação retornada dos links e extrair as informações abaixo:

-ID

-Nome

-Tipo(s)

-Altura

-Peso

-Quantidade de movimentos que pode aprender

### O algoritmo deve se organizar a fim de conseguir encontrar as informações necessárias e salvar em um Banco de Dados. 

### Voce tem total liberdade para escolher quais serviços devem ser utilizados na AWS e como o projeto deve ser organizado.

### É importante deixar claro as ferramentas e a lógica que utilizou para solucionar o problema atraves de um arquivo README.md detalhado.

# Crie um plano de execução deste projeto com sua avaliacao de possibilidades de execucao.

