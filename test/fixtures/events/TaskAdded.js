export default class TaskAdded {
    // ...payload is last: a value that the stored event has already wins.
    static upcasters = [
        // Version 1 to 2: a new property, with a value for the old events.
        (payload) => ({ priority: 'normal', ...payload }),

        // Version 2 to 3: a renamed property.
        ({ title, ...payload }) => ({ name: title, ...payload }),
    ];

    constructor(name, priority) {
        this.name = name;
        this.priority = priority;
    }
}
