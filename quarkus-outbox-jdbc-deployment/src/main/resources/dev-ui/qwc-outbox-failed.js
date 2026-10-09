import { LitElement, html, css } from 'lit';
import { JsonRpc } from 'jsonrpc';
import { columnBodyRenderer } from '@vaadin/grid/lit.js';
import '@vaadin/grid';
import '@vaadin/button';

/**
 * FAILED events (soonest-due-for-retry first, without payloads) — read-only triage, no
 * requeue action: the next polling cycle already retries these on its own
 * (outbox.retry.base-delay), unlike DEAD events which need an operator to act.
 */
export class QwcOutboxFailed extends LitElement {

    jsonRpc = new JsonRpc(this);

    static styles = css`
        :host { display: flex; flex-direction: column; gap: 1em; padding: 1em; height: 100%; }
        vaadin-grid { flex: 1; }
        .error { color: var(--lumo-error-text-color); white-space: pre-wrap; }
    `;

    static properties = {
        _events: { state: true },
        _message: { state: true },
    };

    connectedCallback() {
        super.connectedCallback();
        this._refresh();
    }

    _refresh() {
        this.jsonRpc.getFailedEvents({ offset: 0, limit: 200 })
            .then(response => { this._events = response.result; })
            .catch(error => { this._message = 'Could not load FAILED events: ' + (error?.error?.message ?? error); });
    }

    render() {
        if (!this._events) {
            return html`<div>${this._message ?? 'Loading…'}</div>`;
        }
        return html`
            <div>${this._events.length} FAILED event(s)${this._events.length === 200 ? ' (first 200)' : ''}.
                ${this._message ?? ''}</div>
            <vaadin-grid .items=${this._events} theme="row-stripes" column-reordering-allowed>
                <vaadin-grid-column path="nextRetryAt" header="Next retry" auto-width></vaadin-grid-column>
                <vaadin-grid-column path="eventType" header="Type" auto-width></vaadin-grid-column>
                <vaadin-grid-column path="aggregateType" header="Aggregate type" auto-width></vaadin-grid-column>
                <vaadin-grid-column path="aggregateId" header="Aggregate id" auto-width></vaadin-grid-column>
                <vaadin-grid-column path="retryCount" header="Attempts" auto-width></vaadin-grid-column>
                <vaadin-grid-column header="Last error"
                    ${columnBodyRenderer(e => html`<span class="error">${e.lastError ?? ''}</span>`, [])}></vaadin-grid-column>
            </vaadin-grid>
            <vaadin-button @click=${this._refresh}>Refresh</vaadin-button>`;
    }
}
customElements.define('qwc-outbox-failed', QwcOutboxFailed);
