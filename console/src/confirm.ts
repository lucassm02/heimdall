/** In-app replacement for window.confirm. `ConfirmHost` (ui.tsx) draws the dialog. */
export type Confirmation = {
  title: string
  body?: string
  /** Label of the confirming button. */
  action: string
  /** danger: red, for what cannot be undone. caution: for the rest. */
  tone?: 'danger' | 'caution'
  /** What the action applies to, shown as a card. */
  target?: { name: string; detail: string; tags?: string[] }
  /** Consequences: lost ones get an ✕, kept ones a ✓. */
  effects?: { kept?: boolean; text: string }[]
  /** Text the operator must type before the button unlocks. */
  typed?: string
}
export type PendingConfirmation = Confirmation & { resolve: (ok: boolean) => void }

let host: ((ask: PendingConfirmation) => void) | null = null
export const attachConfirm = (show: typeof host) => { host = show }

/** Resolves true only when the operator confirms. */
export const confirmAction = (ask: Confirmation) => new Promise<boolean>(resolve => {
  if (host) host({ ...ask, resolve })
  else resolve(window.confirm(ask.body ? `${ask.title}\n\n${ask.body}` : ask.title))
})
