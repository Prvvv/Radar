# Radar

### Overview 
rad_ar is a whatsapp based RTT surveillance exploit tool based of the very well done research by Gabriel Karl Gegenhuber in October 2025 called [Careless Whisper](https://arxiv.org/pdf/2411.11194v4).

It leverages how WhatsApp uses client-fanout E2EE one ciphertext per device, each acknowledged by an automatic client-side delivery receipt generated before any user action to turn the network round-trip of a silently delivered packet into a probe of the device's power state; this allows a threat actor to enumerate a number's linked devices, fingerprint their platform, and classify screen-on, screen-off, standby and offline from receipt latency alone. 


![Radar RTT surveillance waveform evidence](Whisperevidence.png)

In certain circumstances by using this exploit on 2 users at once, allows visibility of when those two users are engaged in an active conversation or near one another.

### Features
This concept exploit includes a quick and easy Whatsapp QR code sync via the terminal to access the users account and start monitoring, once synced the user can input any number of choosing granted it is a current saved contact within Whatsapp - no active or past conversation history is needed and the receiving user will not be aware this is running against them.

A red annotation pen and text notes are included in order to help keep logs or make it more clear what the user is currently doing on the device, such as to visualise trends or sudden spikes in TTL.

### Specifications
Thresholds at 400/1000/2000 ms are visible to the user already

- 400ms and below: This is the most likely response time for **active/foreground** use on a device
- 1000ms: This is the most likely response time indicating that the device is in **use, but is likely occupied with another task** such as watching a video, on a call or browsing
- 2000ms and above: This is when a device is slow to respond and not actively searching for responding probes, likely meaning the **screen is off / inactive usage** on the device.

Do note, this only occurs when the device is connected to the internet, no response TTLs will show when it is not. - This does not always mean the device is turned off. 

### Disclaimer 
This tool and its documentation are provided strictly for **educational and defensive security research purposes only**. Do not use this software to track, monitor, surveil, or profile individuals without explicit, informed consent and legal authorization.

