import { AggregateRoot } from '../../../src/index.js';
import NoteAdded from '../events/NoteAdded.js';

export default class NoteAggregateRoot extends AggregateRoot {
    notes = [];

    add(text, tags = []) {
        return this.recordThat(new NoteAdded(text, tags));
    }

    applyEvents(event) {
        switch (event.constructor) {
            case NoteAdded:
                this.notes.push(event.text);
                break;
        }
    }
}
