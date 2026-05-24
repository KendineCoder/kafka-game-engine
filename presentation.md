# Proje Sunum ve Demo Rehberi

Bu belge, proje tesliminde canlı olarak yapılacak demonun (15 dakika demo + 5 dakika Soru/Cevap) adım adım nasıl yürütüleceğini açıklar. 

## 1. Hazırlık ve Başlatma
Projenin çalıştırılması ve UI gösterimi için izlenecek adımlar:
1. **Terminal 1'i açın:** Proje kök dizinine gidin.
   ```bash
   make up
   ```
   Bu komut Kafka altyapısını ve 3 Akka node'unu (Docker üzerinden) ayağa kaldıracaktır.

2. **Tarayıcı Kurulumu:** 
   İki ayrı tarayıcı penceresi (veya sekmesi) açın. İkisinde de yerel projenin `ui/index.html` dosyasını tarayıcıda görüntüleyin.
   - 1. Tarayıcıda sağ üstten **"Light Side (Free Peoples)"** seçin ve "Start Game" butonuna basın.
   - 2. Tarayıcıda sağ üstten **"Dark Side (The Shadow)"** seçin ve "Start Game" butonuna basın.
   - Tüm analiz ve oyun logları iki ekranda asimetrik olarak akmaya başlayacaktır.

## 2. Senaryo 1: Information Hiding (Bilgi Gizleme) (5 Dakika)
**Amaç:** Dark Side'ın Ring Bearer'ın yerini sadece menzile girdiğinde görebildiğini kanıtlamak.
- **Light Side:** Order menüsünden `Frodo / Ring Bearer`'ı seçip hedefini `Weathertop` olarak belirleyin (`ASSIGN_ROUTE` veya `MOVE_UNIT`). Turn'ü bitirin.
- **Dark Side:** Order menüsünden `Witch-King`'i seçip hedefini `Bree` olarak belirleyin. Turn'ü bitirin.
- **Gösterim:** Witch-King'in menzili 2'dir. Frodo Weathertop'a geldiğinde Witch-King onu algılar. Dark Side tarayıcısında (ve loglarında) `RING_BEARER_DETECTED` (Alert) logunu gösterin. Light Side tarayıcısında bu log gözükmeyecektir. Ayrıca API'den çekilen duruma göre Dark Side haritasında Frodo'nun asıl konumu gizli (gizli olarak `""`) kalacaktır, bu kural `EventRouter` ve Actor mekanizmasıyla garanti altına alınmıştır.

## 3. Senaryo 2: Maia Dispatch ve Path Mekanikleri (5 Dakika)
**Amaç:** Farklı birimlerin (Gandalf vs Saruman) aynı komutu (`MAIA_ABILITY`) gönderdiğinde config bazlı farklı sonuçlar ürettiğini göstermek ve Path bloklamayı doğrulamak.
- **Gandalf (Light Side):** `MAIA_ABILITY` komutunu, o an `BLOCKED` olan bir yol (örneğin `bree-to-weathertop`) için gönderin.
  - *Sonuç:* Yol 2 turluğuna `TEMPORARILY_OPEN` (Geçici Açık) durumuna geçecek. UI logunda bunu gösterin.
- **Saruman (Dark Side):** `MAIA_ABILITY` komutunu Güney rotasındaki `fords-of-isen-to-edoras` yolu için gönderin.
  - *Sonuç:* Yol kalıcı olarak yozlaşır ve `surveillanceLevel = 3` olur. `PathCorrupted` logunu gösterin.
- **Bloklama Gösterimi:** Bir FellowshipGuard birimini bir yolun ucuna getirin (örneğin Aragorn) ve Dark Side ile o yolu Nazgul ile bloklamaya (`BLOCK_PATH`) çalışın. Guard orada olduğu sürece bloklamanın başarısız olduğunu loglarda gösterin.

## 4. Senaryo 3: Hata Toleransı (Fault Tolerance) ve Exactly-Once (5 Dakika)
**Amaç:** Cluster node'larından biri çöktüğünde sistemin kendi kendini toparladığını ve verilerin kaybolmadığını göstermek.
- Oyun aktif ve turn işlenirken Terminal'de yeni bir sekme açın ve şu komutu çalıştırın:
  ```bash
  docker stop akka-node-2
  ```
- *Sonuç:* Tarayıcıdaki oyun sekteye uğramaz. Terminal loglarında Akka Cluster'ın shard rebalance işlemi başlattığını ve çöken node'daki Region/Unit aktörlerinin `akka-node-1` ve `akka-node-3`'e taşındığını jüriye gösterin.
- Node'u tekrar başlatın:
  ```bash
  docker start akka-node-2
  ```
- *Exactly-Once Gösterimi:* Frodo'yu `Mount Doom`'a ulaştırın ve `DESTROY_RING` emrini verin. Motoru (docker'ı) tam o anda durdurun. Tekrar başlattığınızda terminalden `kafka-console-consumer --bootstrap-server localhost:9092 --topic game.broadcast --from-beginning` ile bakıldığında `GameOver` event'inin tam olarak 1 kere işlendiğini (idempotence sayesinde kopyalanmadığını) kanıtlayın.
