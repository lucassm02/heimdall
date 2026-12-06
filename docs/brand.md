# Heimdall

**AI Execution Gateway**

*Trust the agent. Control the execution.*

## O que o nome comunica

Heimdall é um gateway de execução supervisionada para agentes de IA. O agente solicita uma operação. As políticas do operador definem quando ela pode seguir, quando precisa de aprovação humana e quando deve ser bloqueada. O histórico permite reconstruir o que foi executado e quem autorizou.

Na mitologia nórdica, Heimdall guarda a ponte entre os mundos e decide quem passa. O nome remete ao papel do produto: nada chega aos sistemas sem passar pelo guardião. Escreva **Heimdall**, com inicial maiúscula. Até a versão 0.5 o projeto se chamava Sentry. Na primeira apresentação do produto, use o descritor **AI Execution Gateway** abaixo do nome. Em materiais em português, a tradução do slogan é *Confie no agente. Controle a execução.*

## Símbolo e cor

O símbolo é o guardião visto de frente: um elmo facetado sobre ombros largos, com a viseira escura e uma gema no centro. Na base, um portal recortado marca a passagem das ações autorizadas. As faces da esquerda são claras e as da direita ficam em sombra. Ao redimensionar, preserve a viseira, a gema e a abertura do portal.

| Cor | Hex | Aplicação |
| --- | --- | --- |
| Ciano claro | `#8FE9FF` | Faces iluminadas do elmo |
| Ciano | `#38BDF8` | Faces médias e destaques da interface |
| Azul petróleo | `#1596C7` | Faces em sombra |
| Azul profundo | `#0A5A8C` | Sombra mais escura dos ombros |
| Azul de fundo | `#0B1626` | Fundo da assinatura principal e viseira |
| Branco azulado | `#F5F8FC` | Nome sobre fundo escuro |

## Escolha da assinatura

| Situação | Arquivo | Tamanho sugerido em tela |
| --- | --- | --- |
| Cabeçalho, documentação ou abertura de apresentação | `logo/heimdall-horizontal-dark-3840.png` (principal) | A partir de 288 px de largura |
| A mesma situação sobre fundo escuro próprio | `logo/heimdall-horizontal-transparent-3840.png` (letras claras) | A partir de 288 px de largura |
| Quando o descritor ficaria ilegível | `logo/heimdall-wordmark-dark-3840.png` ou `logo/heimdall-wordmark-transparent-3840.png` | A partir de 160 px de largura |
| Avatar, menu recolhido ou botão que já identifica o produto | `icon/heimdall-icon-transparent-*.png` ou `icon/heimdall-icon-dark-*.png` | A partir de 24 px de largura |
| Aba do navegador | `icon/heimdall.ico` ou `icon/heimdall-icon-transparent-32.png` | 16, 32 ou 48 px |

As versões `-dark` têm fundo azul sólido. As versões `-transparent` têm letras claras e fundo transparente, para uso sobre fundos escuros. Reserve ao redor do símbolo pelo menos um quarto da largura dele como área livre, exceto no favicon.

## Tipografia e composição

O nome usa uma sans geométrica em negrito e o descritor a mesma família em peso regular. Em páginas e interfaces, use `"Segoe UI", system-ui, sans-serif`.

Em capas, use o slogan como uma frase independente abaixo da assinatura, fora da margem do logo. Em ícones de navegação e avatares, use apenas o símbolo.

## Arquivos

Todos os arquivos ficam em [`docs/assets/`](assets/):

- **logo/** — assinaturas horizontais em 3840 px: `heimdall-horizontal-*` (com o descritor) e `heimdall-wordmark-*` (só o nome), cada uma em `-dark` (fundo azul) e `-transparent`. `heimdall-horizontal-dark-1536.png` é a versão original em 1536 × 512 px.
- **icon/** — o símbolo de 16 a 2048 px, em `-dark` e `-transparent`, e `heimdall.ico` com várias resoluções.
- **vector/** — `heimdall-icon.svg`, o símbolo em vetor.
- **banner/** — `heimdall-github-social-banner.png` (1280 × 640 px), a prévia do repositório em redes sociais.
- **screenshots/** — capturas do console usadas no README.
- Os ícones do aplicativo ficam em `console/src-tauri/icons/`, e os do console web em `console/public/`.

Quando a assinatura identificar o produto sozinha, use o texto alternativo `Heimdall — AI Execution Gateway`. Se o mesmo nome já estiver escrito ao lado do ícone, use `alt=""` na imagem para evitar leitura duplicada.
