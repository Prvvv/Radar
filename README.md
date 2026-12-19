# Radar

### Overview 
rad_ar is a whatsapp based RTT surveillance exploit tool based of the very well done research by Gabriel Karl Gegenhuber in October 2025 called [Careless Whisper](https://arxiv.org/pdf/2411.11194v4).

It leverages how WhatsApp uses client-fanout E2EE one ciphertext per device, each acknowledged by an automatic client-side delivery receipt generated before any user action to turn the network round-trip of a silently delivered packet into a probe of the device's power state; this allows a threat actor to enumerate a number's linked devices, fingerprint their platform, and classify screen-on, screen-off, standby and offline from receipt latency alone. 


<img src="https://i.ibb.co/xK1CJqJn/Whisperevidence.png">

In certain circumstances by using this exploit on 2 users at once, allows visibility of when those two users are engaged in an active conversation or near one another.


