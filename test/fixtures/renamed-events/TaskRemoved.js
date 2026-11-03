// The event store has older events of this class with the name TaskDeleted.
export default class TaskRemoved {
    static formerNames = ['TaskDeleted'];

    constructor(name) {
        this.name = name;
    }
}
