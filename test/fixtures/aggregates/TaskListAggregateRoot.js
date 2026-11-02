import { AggregateRoot } from '../../../src/index.js';
import TaskAdded from '../events/TaskAdded.js';
import TaskRemoved from '../events/TaskRemoved.js';

// The event store has older events of this class with the name TodoListAggregateRoot.
export default class TaskListAggregateRoot extends AggregateRoot {
    static formerNames = ['TodoListAggregateRoot'];

    tasks = [];
    history = [];

    add(name, priority = 'normal') {
        return this.recordThat(new TaskAdded(name, priority));
    }

    remove(name) {
        return this.recordThat(new TaskRemoved(name));
    }

    applyEvents(event) {
        this.history.push(event);

        switch (event.constructor) {
            case TaskAdded:
                this.tasks.push({ name: event.name, priority: event.priority });
                break;

            case TaskRemoved:
                this.tasks = this.tasks.filter((task) => task.name !== event.name);
                break;
        }
    }
}
