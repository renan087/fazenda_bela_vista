"""SiSFarm Scanner: agente local que acha o scanner da máquina (Windows e Mac) e entrega as páginas à página do SiSFarm/SiSGeo.

Roda só em 127.0.0.1, responde só aos endereços do SiSFarm e cada site precisa ser autorizado uma vez pela pessoa
(janela do próprio sistema). Não guarda documentos: as páginas vão direto para a página, que manda ao servidor.
"""

VERSION = "0.2.1"
