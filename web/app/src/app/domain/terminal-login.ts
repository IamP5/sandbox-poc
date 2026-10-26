// A vendor's own sign-in, driven in a sandbox terminal: the page types the login command, reads what the CLI prints,
// and shows the person only a sign-in link on the vendor's own hosts. Anything in the sandbox could print a link, so
// a link is taken only from output after the login command, and only when its host is on the recipe's list.

export interface LoginRecipe {
  readonly login: string;
  readonly linkHosts: readonly string[];
  /** in_session: a code comes back from the vendor page; device_code: the CLI shows a code to enter there; token: the CLI reads a token. */
  readonly expects: 'paste_code' | 'device_code' | 'token';
}

export type LoginPhase =
  | { readonly phase: 'idle' }
  | { readonly phase: 'opening' }
  | { readonly phase: 'waiting_link' }
  | { readonly phase: 'waiting_code'; readonly link: string; readonly prompted: boolean }
  | { readonly phase: 'device'; readonly link: string; readonly userCode: string | null }
  | { readonly phase: 'token' }
  | { readonly phase: 'code_sent'; readonly link: string | null; readonly sentAt: number; readonly back: boolean }
  | { readonly phase: 'connected' }
  | { readonly phase: 'failed'; readonly why: string };

const OSC = /\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)/g;
const CSI = /\x1b\[[0-9;?]*[ -/]*[@-~]/g;

export function plain(text: string): string {
  return text.replace(OSC, '').replace(CSI, '').replace(/\r/g, '');
}

/** What the CLI printed since the login command was typed. */
export function sinceLogin(output: string, recipe: LoginRecipe): string {
  const at = output.lastIndexOf(recipe.login);
  return at < 0 ? '' : output.slice(at);
}

/** The link from the CLI's OSC 8 hyperlink (whole even when the terminal wraps it), else the first printed URL. */
export function signInLink(raw: string, hosts: readonly string[]): string | null {
  const osc = raw.match(/\x1b\]8;[^;\x07\x1b]*;(https?:\/\/[^\x07\x1b]+)(?:\x07|\x1b\\)/);
  const text = plain(raw).match(/(https?:\/\/[^\s'"<>]+)/);
  const candidate = osc?.[1] ?? text?.[1];
  if (!candidate) return null;
  return allowedLink(candidate, hosts);
}

export function allowedLink(candidate: string, hosts: readonly string[]): string | null {
  try {
    const url = new URL(candidate);
    const local = url.hostname === 'localhost' && url.pathname === '/stub-oauth';
    return hosts.includes(url.hostname) && (url.protocol === 'https:' || local) ? url.href : null;
  } catch {
    return null;
  }
}

const atShell = (text: string): boolean => text.includes('\n') && /[$#]\s*$/.test(text);

/** The device code a CLI shows for its vendor page, e.g. "ABCD-12345". */
export function deviceCode(text: string): string | null {
  return text.match(/\b([A-Z0-9]{4,5}-[A-Z0-9]{4,6})\b/)?.[1] ?? null;
}

/** Advance the sign-in by what the terminal printed so far (the whole output of this attempt). */
export function readOutput(state: LoginPhase, recipe: LoginRecipe, output: string): LoginPhase {
  const raw = sinceLogin(output, recipe);
  const clean = plain(raw);
  switch (state.phase) {
    case 'waiting_link': {
      if (!raw) return state;
      if (recipe.expects === 'token') return /token:\s*$/i.test(clean) ? { phase: 'token' } : endedEarly(state, clean);
      const link = signInLink(raw, recipe.linkHosts);
      if (link && recipe.expects === 'device_code') {
        const code = deviceCode(clean.slice(clean.indexOf('\n') + 1));
        return { phase: 'device', link, userCode: code };
      }
      if (link) return { phase: 'waiting_code', link, prompted: /Paste code here/i.test(clean) };
      if (/https?:\/\/\S/.test(clean.slice(clean.indexOf('\n') + 1))) {
        return { phase: 'failed', why: 'the sign-in link does not point at the vendor, so the page will not show it' };
      }
      return endedEarly(state, clean);
    }
    case 'waiting_code':
      return !state.prompted && /Paste code here/i.test(clean) ? { ...state, prompted: true } : state;
    case 'device': {
      if (state.userCode) return state;
      const code = deviceCode(clean.slice(clean.indexOf('\n') + 1));
      return code ? { ...state, userCode: code } : state;
    }
    case 'code_sent':
      // The CLI is back at the shell after success too. Only the session's own state says whether it counted.
      return !state.back && atShell(clean.slice(state.sentAt)) ? { ...state, back: true } : state;
    default:
      return state;
  }
}

function endedEarly(state: LoginPhase, clean: string): LoginPhase {
  if (!atShell(clean)) return state;
  const said = clean.split('\n').slice(1, -1).join(' ').trim();
  return { phase: 'failed', why: `the sign-in command ended without a sign-in link${said ? `: ${said}` : ''}` };
}

/** Once a code or token is typed: remember where the output stood, to tell what the CLI printed after it. */
export function codeSent(state: LoginPhase, recipe: LoginRecipe, output: string): LoginPhase {
  const link = state.phase === 'waiting_code' || state.phase === 'device' ? state.link : null;
  return { phase: 'code_sent', link, sentAt: plain(sinceLogin(output, recipe)).length, back: false };
}

/** What the page shows of the terminal: plain text, with every code the person typed masked. */
export function shownLog(output: string, masks: readonly string[]): string {
  let shown = plain(output);
  for (const m of masks) shown = shown.replaceAll(m, '[hidden]');
  return shown.slice(-4000);
}
