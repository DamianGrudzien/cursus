import { LitElement, html, css } from 'lit';
import { JsonRpc } from 'jsonrpc';
import { columnBodyRenderer } from '@vaadin/grid/lit.js';
import '@vaadin/grid';
import '@vaadin/button';

/**
 * FAILED events (soonest-due-for-retry first, without payloads) — read-only triage, no
 * requeue action: each is retried on its own once its next retry is due, unlike DEAD events,
 * which need an operator to act.
 */
export class QwcOutboxFailed extends LitElement {

    jsonRpc = new JsonRpc(this);

    static styles = css`
        :host { display: flex; flex-direction: column; gap: 1em; padding: 1em; height: 100%; }
        vaadin-grid { flex: 1; }
        /* Two lines at most; the full text is in the tooltip. Same layout as qwc-outbox-dead.js. */
        .error {
            color: var(--lumo-error-text-color);
            display: -webkit-box;
            -webkit-line-clamp: 2;
            -webkit-box-orient: vertical;
            overflow: hidden;
            white-space: normal;
            word-break: break-word;
        }
    `;

    static properties = {
        _events: { state: true },
        _message: { state: true },
        _error: { state: true },
    };

    connectedCallback() {
        super.connectedCallback();
        this._refresh();
    }

    _refresh() {
        this.jsonRpc.getFailedEvents({ offset: 0, limit: 200 })
            .then(response => { this._events = response.result; this._error = null; })
            .catch(error => { this._error = 'Could not load FAILED events: ' + (error?.error?.message ?? error); });
    }

    render() {
        if (!this._events) {
            return this._error
                ? html`<div>${this._error}</div><vaadin-button @click=${this._refresh}>Retry</vaadin-button>`
                : html`<div>Loading…</div>`;
        }
        return html`
            <div>${this._events.length} FAILED event(s)${this._events.length === 200 ? ' (first 200)' : ''}.
                ${this._error ?? this._message ?? ''}</div>
            <vaadin-grid .items=${this._events} theme="row-stripes" column-reordering-allowed>
                <!-- Fixed identifier widths, the rest of the row for the error - see qwc-outbox-dead.js. -->
                <vaadin-grid-column path="nextRetryAt" header="Next retry" width="13rem" flex-grow="0"></vaadin-grid-column>
                <vaadin-grid-column path="eventType" header="Type" width="9rem" flex-grow="0"></vaadin-grid-column>
                <vaadin-grid-column path="aggregateType" header="Aggregate type" width="8rem" flex-grow="0"></vaadin-grid-column>
                <vaadin-grid-column path="aggregateId" header="Aggregate id" width="12rem" flex-grow="0"></vaadin-grid-column>
                <vaadin-grid-column path="retryCount" header="Attempts" width="5rem" flex-grow="0"></vaadin-grid-column>
                <vaadin-grid-column header="Last error" width="14rem" flex-grow="1"
                    ${columnBodyRenderer(e => html`<span class="error" title=${e.lastError ?? ''}>${e.lastError ?? ''}</span>`, [])}></vaadin-grid-column>
            </vaadin-grid>
            <vaadin-button @click=${this._refresh}>Refresh</vaadin-button>`;
    }
}
customElements.define('qwc-outbox-failed', QwcOutboxFailed);
