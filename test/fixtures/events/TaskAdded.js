export default class TaskAdded {
    static upcasters = [
        // Version 1 to 2: a new property, with a value for the old events.
        (payload) => ({ ...payload, priority: 'normal' }),

        // Version 2 to 3: a renamed property.
        ({ title, ...payload }) => ({ ...payload, name: title }),
    ];

    constructor(name, priority) {
        this.name = name;
        this.priority = priority;
    }
}
