import { LoginRecipe, readOutput, signInLink, shownLog } from './terminal-login';

const claude: LoginRecipe = { login: 'claude auth login --claudeai', linkHosts: ['claude.ai', 'claude.com'], expects: 'paste_code' };
const stubPlan: LoginRecipe = { login: 'aidlc-stub-login --oauth', linkHosts: ['localhost'], expects: 'paste_code' };
const codex: LoginRecipe = { login: 'codex login --device-auth', linkHosts: ['auth.openai.com'], expects: 'device_code' };
const stubSeat: LoginRecipe = { login: 'aidlc-stub-login --enroll', linkHosts: [], expects: 'token' };

const osc8 = (url: string) => `\x1b]8;;${url}\x07${url}\x1b]8;;\x07`;

describe('terminal sign-in', () => {
  it('shows the OSC 8 sign-in link printed after the login command', () => {
    const out = `$ claude auth login --claudeai\r\nIf the browser didn't open, visit: ${osc8('https://claude.ai/oauth/authorize?x=1')}\r\nPaste code here if prompted > `;
    expect(readOutput({ phase: 'waiting_link' }, claude, out)).toEqual({ phase: 'waiting_code', link: 'https://claude.ai/oauth/authorize?x=1', prompted: true });
  });

  it('ignores a link printed before the login command', () => {
    const out = `visit: https://claude.ai/evil\r\n$ claude auth login --claudeai\r\n`;
    expect(readOutput({ phase: 'waiting_link' }, claude, out)).toEqual({ phase: 'waiting_link' });
  });

  it('refuses a link on another host, and plain http except the stub sign-in page', () => {
    expect(signInLink('visit: https://evil.example/claude.ai', claude.linkHosts)).toBeNull();
    expect(signInLink('visit: http://claude.ai/x', claude.linkHosts)).toBeNull();
    expect(signInLink(`visit: ${osc8('http://localhost:8090/stub-oauth?code=true')}`, stubPlan.linkHosts)).toBe('http://localhost:8090/stub-oauth?code=true');
    expect(signInLink('visit: http://localhost:8090/other', stubPlan.linkHosts)).toBeNull();
    const out = '$ claude auth login --claudeai\r\nvisit: https://evil.example/x\r\n';
    expect(readOutput({ phase: 'waiting_link' }, claude, out).phase).toBe('failed');
  });

  it('fails when the CLI returns to the shell without a link', () => {
    const out = '$ claude auth login --claudeai\r\nclaude: command not found\r\n$ ';
    expect(readOutput({ phase: 'waiting_link' }, claude, out)).toEqual({ phase: 'failed', why: 'the sign-in command ended without a sign-in link: claude: command not found' });
  });

  it('reads a device link and its one-time code', () => {
    const out = '$ codex login --device-auth\r\n1. Open this link\r\n   https://auth.openai.com/codex/device\r\n2. Enter this one-time code\r\n   WXYZ-12345\r\n';
    expect(readOutput({ phase: 'waiting_link' }, codex, out)).toEqual({ phase: 'device', link: 'https://auth.openai.com/codex/device', userCode: 'WXYZ-12345' });
  });

  it('asks for a token when the stub login prompts for one', () => {
    expect(readOutput({ phase: 'waiting_link' }, stubSeat, '$ aidlc-stub-login --enroll\r\nPaste a fake token: ')).toEqual({ phase: 'token' });
  });

  it('masks what the person typed in the shown log', () => {
    expect(shownLog('code: abc123\r\n', ['abc123'])).toBe('code: [hidden]\n');
  });
});
