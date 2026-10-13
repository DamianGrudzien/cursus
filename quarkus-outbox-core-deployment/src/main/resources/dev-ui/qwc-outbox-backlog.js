import { LitElement, html, css } from 'lit';
import { JsonRpc } from 'jsonrpc';
import '@vaadin/button';

/**
 * Outbox backlog: the same numbers as the outbox.backlog.* gauges, refreshed on demand.
 * "Blocked" = PENDING events waiting behind a FAILED (or blocking DEAD) event of their aggregate.
 */
export class QwcOutboxBacklog extends LitElement {

    jsonRpc = new JsonRpc(this);

    static styles = css`
        :host { display: flex; flex-direction: column; gap: 1em; padding: 1em; }
        .tiles { display: grid; grid-template-columns: repeat(auto-fill, minmax(12em, 1fr)); gap: 1em; }
        .tile { border: 1px solid var(--lumo-contrast-20pct); border-radius: var(--lumo-border-radius-m); padding: 0.75em 1em; }
        .value { font-size: var(--lumo-font-size-xxl); font-weight: bold; }
        .label { color: var(--lumo-secondary-text-color); }
        .warn .value { color: var(--lumo-error-text-color); }
    `;

    static properties = {
        _backlog: { state: true },
        _error: { state: true },
    };

    connectedCallback() {
        super.connectedCallback();
        this._refresh();
    }

    _refresh() {
        this.jsonRpc.getBacklog()
            .then(response => { this._backlog = response.result; this._error = null; })
            .catch(error => { this._error = error?.error?.message ?? String(error); });
    }

    // Missing (null on the server, dropped by JSON-RPC): the storage module has no
    // OutboxStatsProvider, so this number isn't available.
    _tile(label, value, warn = false) {
        return html`<div class="tile ${warn && value > 0 ? 'warn' : ''}">
            <div class="value">${value ?? 'n/a'}</div><div class="label">${label}</div></div>`;
    }

    render() {
        if (this._error) {
            return html`<div>Could not read the outbox backlog: ${this._error}</div>
                <vaadin-button @click=${this._refresh}>Retry</vaadin-button>`;
        }
        if (!this._backlog) {
            return html`<div>Loading…</div>`;
        }
        const b = this._backlog;
        return html`
            <div class="tiles">
                ${this._tile('PENDING', b.pending)}
                ${this._tile('Oldest PENDING (s)', b.oldestPendingAgeSeconds)}
                ${this._tile('FAILED', b.failed, true)}
                ${this._tile('DEAD', b.dead, true)}
                ${this._tile('Blocked aggregates', b.blockedAggregates, true)}
                ${this._tile('PENDING behind them', b.blockedPending, true)}
            </div>
            <vaadin-button @click=${this._refresh}>Refresh</vaadin-button>`;
    }
}
customElements.define('qwc-outbox-backlog', QwcOutboxBacklog);
