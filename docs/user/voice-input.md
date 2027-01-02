# Voice input

Press the microphone or `mod+shift+d` on web or desktop. **Stop** lets you review the draft. **Send** finishes and submits immediately. Escape discards. Browser recording needs HTTPS or localhost. Use desktop for remote HTTP hosts.

## Choose where audio goes

Open **Settings → Voice → Transcribe with** (**Transcribe on** on mobile).

- **On device**. Mobile defaults to local recognition on iOS 26+ or Android 12+ with compatible Google speech services. Keep Android open. macOS 26+ desktop also offers Apple Speech.
- **Connected environment**. Select the machine and download a model there. The host discards audio after transcription and won't silently switch hosts. M4A needs FFmpeg on the host's `PATH`.
- **Cloud**. Configure a key or [secret](./secrets.md) on the environment. It forwards audio to OpenAI, Grok, OpenRouter or ElevenLabs.

**Clean up transcripts** sends the transcript and surrounding draft to a [text generation model](./text-generation.md), even after local dictation. Leave it off to avoid that extra request.

## Send a recording

Enable **Raw audio** for compatible models. Recordings can upload as soon as attached, skip transcription and remain in sent messages. Other models still dictate. Codex needs a CLI connection for audio. [Antigravity](./providers-antigravity.md#skills-and-attachments) allows 20 MiB per audio file. Audio-capable ACP agents receive up to 10 MiB of WAV per message.

## Troubleshooting

Under **Settings → Voice → Advanced**, use **Test microphone** for local playback, check microphone priority and choose **Models → Use model** after downloading. Add unusual terms to your dictionary. To hide the microphone turn off both transcription and raw audio, or disable **Enable dictation** on mobile.

## System dictation broker (desktop)

The desktop app also connects to a [dictation-api](https://github.com/sirati/dictation-api) broker (Desktop Dictation Protocol 0.1) running in your session, so a dictation engine started outside T3 Code can dictate directly into it.

- The broker offers each dictation to the focused window. T3 Code binds it to the field and selection that had focus, so the transcript lands there even after you switch threads. If that field is gone, T3 Code reports a failure to the broker instead of inserting the text elsewhere.
- When another application has an active dictation and you focus T3 Code, fields display a **Move dictation here** control to claim that session into T3 Code.
- While the broker records, T3 Code shows coarse frequency bands or voice level, revisable live partial transcripts without mutating the document until final delivery, stall and retry status indicators, a finish control when the engine supports end-of-dictation intent, and an × button to cancel the session.
- One draft never receives two transcripts at once: in-app voice input waits until a broker dictation ends, and the broker's offers are declined while in-app voice input runs.
