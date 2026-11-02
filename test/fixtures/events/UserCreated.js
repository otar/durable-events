export default class UserCreated {
    constructor(email, passwordHash) {
        this.email = email;
        this.passwordHash = passwordHash;
    }
}
