# KafkaMonitor

| Setting | Value |
|---------|-------|
| **Interactivity Mode** | Server |
| **Interactivity Scope** | Global |

## Rendering configuration

This project uses global Interactive Server with prerendering.
All pages are interactive through `<Routes @rendermode="InteractiveServer" />` in `App.razor`.

## Adding components

- Create routable pages in `Components/Pages/` and shared components in `Components/`.
- All pages are interactive. Do not add per-page render mode directives.

## Data access

- Kafka clients and connection configuration stay on the server.
- Do not serialize credentials into UI components or browser storage.
- Each Kafka browsing consumer uses a unique monitor group id and does not auto-commit or auto-store offsets.

## Environment constraints

- Components run on the server over SignalR.
- `HttpContext` is unavailable during an interactive circuit.
- Every connected user holds a SignalR circuit on the server.
