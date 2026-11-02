export { EventStore } from '../src/index.js';

export default {
    fetch() {
        return new Response(null, { status: 404 });
    },
};
