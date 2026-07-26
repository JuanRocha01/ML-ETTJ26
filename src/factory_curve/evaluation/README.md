# Avaliação das metodologias de curva

O módulo `factory_curve.evaluation` compara `flat_forward`, `bootstrapping`,
`nelson_siegel`, `svensson` e `kernel_ridge` usando a mesma grade BU/252 e
os mesmos dados de mercado. Cada família de métricas implementa o protocolo
`MetricCalculator`; o `CurveEvaluationService` apenas injeta os dados,
executa as calculadoras e combina tabelas de mesmo contrato.

## Convenções

- taxas são efetivas anuais em decimal;
- a cotação DI x PRE refinada, armazenada em pontos percentuais, é multiplicada
  por `swap_rate_scale=0.01`;
- LTN e equivalentes zero cupom de swaps usam notional 1.000;
- o prazo é sempre medido em dias úteis e o ano possui 252 dias úteis;
- uma observação sem data ou prazo correspondente na curva não entra na
  métrica, mas permanece identificável na fonte de mercado.

## Métricas

### Ajuste em taxa

O erro é `taxa_curva - taxa_mercado`. A amostra in-sample contém somente LTN
no prazo `bd_to_maturity`. A amostra out-of-sample contém DI x PRE. São salvos
os erros ponto a ponto, métricas diárias e o resumo global com RMSE, MAE, viés
e maior erro absoluto.

### Reprecificação

Para prazo `bd`, taxa `y` e notional `N`:

```text
P = N / (1 + y) ** (bd / 252)
```

No in-sample, o preço estimado é comparado ao `market_pu` da LTN. No
out-of-sample, a taxa DI x PRE e a taxa da curva são transformadas em preços
zero cupom teóricos comparáveis. `pricing_status` distingue observações
válidas, taxas estimadas fora do domínio (`y <= -1`) e preços que excederiam a
representação numérica; somente preços válidos entram nas métricas agregadas.

### PCA temporal

O PCA é ajustado às variações diárias das curvas nos vértices mensais
(`pca_tenor_step_bd=21`). Os três componentes são associados, por máxima
similaridade dos loadings e com sinal normalizado, aos formatos de nível,
inclinação e curvatura. Scores diários e loadings são salvos separadamente.

### Forwards e não arbitragem

Primeiro calcula-se:

```text
log D(t) = -(t / 252) * log(1 + z(t))
```

O forward efetivo anual de cada intervalo da grade é derivado da diferença de
`log D`. A saída diária informa mínimo, máximo, média e proporção de violações.
As violações detalhadas incluem taxa inválida e forward fora dos limites
econômicos configurados. Por padrão, a curva nominal BRL usa o intervalo
`[0%, 100%]`; esses limites são diagnósticos configuráveis, não uma afirmação
de que taxas negativas sejam matematicamente impossíveis em todo regime.
`annualized_log_forward` preserva a magnitude de forwards tão extremos que sua
conversão para taxa efetiva não seria numericamente representável.

### Rolldown

O rolldown é um teste da curva calibrada, sem seleção de ISIN, preço ou outro
dado de produto. Para cada mês, toma-se o primeiro par de curvas disponível em
dias úteis consecutivos D e D+1. São avaliados quatro vértices fixos: um curto,
dois médios e um longo, definidos nos parâmetros.

Se `P_D(t)` é o fator de desconto da curva em D para `t` dias úteis, o
transporte exato por um dia, condicionado à curva de D, é:

```text
P̂_D+1(t) = P_D(t + 1) / P_D(1)
log P̂_D+1(t) = log P_D(t + 1) - log P_D(1)
```

A divisão por `P_D(1)` reancora o fator de desconto na nova data-base. A
previsão direta usa `log P_D(t+1)` exatamente. A previsão de Taylor aproxima
esse termo no espaço de log-desconto:

```text
log P_D(t + 1) ≈ log P_D(t) + g'(t) + 0,5 g''(t)
```

As derivadas são estimadas por diferenças centrais no passo configurado. As
duas previsões são reconvertidas para taxa zero no mesmo vértice `t` e
comparadas com a curva efetivamente calibrada em D+1.

O erro direto mede a inovação da curva calibrada em D+1 frente ao cenário de
forwards congelados em D; portanto, pode refletir movimento de mercado e ruído
de calibração. Já a diferença `Taylor - direto` isola somente o erro da
aproximação local de segunda ordem. A métrica
`taylor_transport_fidelity` mede a fração da variação do transporte exato
reproduzida por Taylor: valores próximos de 1 indicam que inclinação e
curvatura locais explicam bem o rolldown mecânico; valores baixos ou negativos
indicam que a expansão local não representa adequadamente esse deslocamento.
Ela não mede quanto do movimento de mercado em D+1 foi previsto.

## Execução

Com as matrizes diárias já materializadas:

```powershell
kedro run --pipeline factory_curve_evaluation
```

Do tratamento das curvas até os resultados:

```powershell
kedro run --pipeline factory_curve_evaluation_full
```

Os resultados são gravados em:

```text
data/08_reporting/factory_curve/evaluation/
```
