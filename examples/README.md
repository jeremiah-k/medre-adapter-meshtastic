# Bridge configuration examples

Complete MEDRE bridge templates that combine this repository's Meshtastic
adapter with other transports. Each file is a working configuration shape:
adapter stanzas in filename order and one bidirectional route for every
adapter pair, validated with `medre config check` and `medre routes plan`.

Copy a template, replace the placeholder hosts, rooms, channels, and IDs
with your own values, then run the two check commands before
`medre run --config <file>`.

No template contains credentials or tokens. Supply credentials through
environment overrides (`MEDRE_ADAPTER__<TOKEN>__<FIELD>`) or the setup
commands in the [setup guide](../docs/setup.md); see also the main
[README](../README.md).

Partner adapter repositories:
[MeshCore](https://github.com/jeremiah-k/medre-adapter-meshcore),
[Bitchat](https://github.com/jeremiah-k/medre-adapter-bitchat),
[LXMF](https://github.com/jeremiah-k/medre-adapter-lxmf),
[Matrix](https://github.com/jeremiah-k/medre-adapter-matrix),
[SimpleX Chat](https://github.com/jeremiah-k/medre-adapter-simplexchat),
[Chatmail](https://github.com/jeremiah-k/medre-adapter-chatmail),
[XMPP](https://github.com/jeremiah-k/medre-adapter-xmpp).

## Pick a template by the transports you want to join

Pick a template by the transports you want to join:

- Bridge the radio to another LoRa mesh or off-grid transport: start with a
  one-to-one mesh pairing below.
- Bridge the radio to a privacy-focused or FOSS chat platform: pick a chat
  pairing.
- Study a larger fan-out, or run one, before composing your own: use a
  multi-adapter reference, which routes every adapter pair in the file.

## Mesh and off-grid pairings

| File                                                 | Adapters              | Purpose                                                     |
| ---------------------------------------------------- | --------------------- | ----------------------------------------------------------- |
| [meshtastic-meshcore.yaml](meshtastic-meshcore.yaml) | Meshtastic + MeshCore | Two LoRa mesh networks over TCP-connected companion radios. |
| [meshtastic-bitchat.yaml](meshtastic-bitchat.yaml)   | Meshtastic + Bitchat  | LoRa radio channel to the Bitchat `#mesh` room.             |
| [meshtastic-lxmf.yaml](meshtastic-lxmf.yaml)         | Meshtastic + LXMF     | LoRa radio channel to an LXMF relay on Reticulum.           |

## Privacy and FOSS chat pairings

| File                                                       | Adapters                  | Purpose                                         |
| ---------------------------------------------------------- | ------------------------- | ----------------------------------------------- |
| [matrix-meshtastic.yaml](matrix-meshtastic.yaml)           | Matrix + Meshtastic       | Homeserver room to the radio's default channel. |
| [meshtastic-simplexchat.yaml](meshtastic-simplexchat.yaml) | Meshtastic + SimpleX Chat | Radio channel to a SimpleX Chat group.          |
| [meshtastic-chatmail.yaml](meshtastic-chatmail.yaml)       | Meshtastic + Chatmail     | Radio channel to a Delta Chat chat.             |
| [meshtastic-xmpp.yaml](meshtastic-xmpp.yaml)               | Meshtastic + XMPP         | Radio channel to an XMPP multi-user chat.       |

## Multi-adapter reference configurations

| File                                                                               | Adapters                                 | Purpose                                                   |
| ---------------------------------------------------------------------------------- | ---------------------------------------- | --------------------------------------------------------- |
| [meshtastic-meshcore-bitchat.yaml](meshtastic-meshcore-bitchat.yaml)               | Meshtastic + MeshCore + Bitchat          | Three transports, three routes, every pair bridged.       |
| [matrix-meshtastic-meshcore-bitchat.yaml](matrix-meshtastic-meshcore-bitchat.yaml) | Matrix + Meshtastic + MeshCore + Bitchat | Four transports, six routes, every pair bridged.          |
| [meshtastic-meshcore-bitchat-lxmf.yaml](meshtastic-meshcore-bitchat-lxmf.yaml)     | Meshtastic + MeshCore + Bitchat + LXMF   | Four off-grid transports, six routes, every pair bridged. |

## Notes

- Bitchat support is in development and the templates use the temporary
  LitChat 0.2.0 subprocess backend (`/opt/litchat/litchat --headless-mesh`);
  it requires a Linux host with BlueZ for the Bluetooth mesh link.
- Matrix templates use `encryption_mode: plaintext` for simplicity. For
  encrypted rooms, follow the Matrix adapter setup guide and configure the
  room with `e2ee_required` instead.
- SimpleX Chat examples set `runtime.adapter_start_timeout_seconds: 120`
  to fit the native SimpleX client's startup budget.
